// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The LakeSoul metadata client for the postgres database.

use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env, fs, vec,
};

use futures::future::BoxFuture;
use postgres::Config;
use prost::Message;
use tokio::sync::Mutex;
use url::Url;

use lakesoul_metadata_proto::entity::{
    self, CommitOp, DataCommitInfo, JniWrapper, MetaInfo, Namespace, PartitionInfo,
    SnapshotCommitInfo, SnapshotInfo, SnapshotTagInfo, TableInfo, TableNameId,
    TablePathId,
};

use crate::error::{LakeSoulMetaDataError, Result};
use crate::pooled_client::{PooledClient, QueryType};
use crate::transfusion::{DataFileInfo, parse_table_info_partitions};
use crate::{
    DaoType, DataFileOp, PARAM_DELIM, PARTITION_DESC_DELIM, clean_meta_for_test,
    create_connection, execute_insert, execute_query, execute_update,
};

/// Per-partition publication locks shared by all clones of one metadata
/// client. A metadata commit claims one version slot `(table, partition,
/// version)` per partition; without a lock, concurrent writers all plan the
/// same slot and only one wins, so N writers need up to N retry rounds. Holding
/// a lock across read-plan-publish serializes same-process writers on the
/// slot they already contend on, so they succeed without burning the retry
/// budget. Different partitions and tables still commit concurrently.
type CommitLocks = Arc<std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>>;

/// The metadata client for the postgres database.
pub struct MetaDataClient {
    /// The pooled client for the postgres database.
    client: Arc<Mutex<PooledClient>>,
    /// The maximum number of retries for the postgres database.
    max_retry: usize,
    /// The encoded secret for the postgres database.
    secret: String,
    /// Per-partition publication locks, shared by every clone.
    commit_locks: CommitLocks,
}

impl Clone for MetaDataClient {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            max_retry: self.max_retry,
            secret: self.secret.clone(),
            commit_locks: Arc::clone(&self.commit_locks),
        }
    }
}

impl Debug for MetaDataClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetaDataClient")
            .field("client", &"{pg_client}")
            .field("max_retry", &self.max_retry)
            .finish()
    }
}

pub type MetaDataClientRef = Arc<MetaDataClient>;

/// The parts of a table definition a read-modify-write statement is planned
/// against. A commit re-reads them under its identity lock and refuses to
/// publish rows whose schema no longer describes them.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TableIdentity {
    table_name: String,
    table_namespace: String,
    table_schema: String,
    partitions: String,
    properties: String,
    schema_hash: String,
}

impl TableIdentity {
    fn from_table_info(table_info: &TableInfo) -> Self {
        Self {
            table_name: table_info.table_name.clone(),
            table_namespace: table_info.table_namespace.clone(),
            table_schema: table_info.table_schema.clone(),
            partitions: table_info.partitions.clone(),
            properties: table_info.properties.clone(),
            schema_hash: table_info.table_schema_arrow_ipc_json_hash.clone(),
        }
    }

    fn from_row(row: &tokio_postgres::Row) -> Self {
        Self {
            table_name: row.get(1),
            table_namespace: row.get(2),
            table_schema: row.get(3),
            partitions: row.get(4),
            properties: row.get::<_, serde_json::Value>(5).to_string(),
            schema_hash: row.get::<_, Option<String>>(6).unwrap_or_default(),
        }
    }
}

/// Lock `expected`'s `table_info` row, require it to still be `expected`, and
/// apply `update`, all inside the caller's `transaction`.
///
/// Kept separate from [`MetaDataClient::alter_table_definition`] so a
/// transaction that also publishes data files can change the definition in
/// the same metadata transaction.
pub(crate) async fn apply_table_definition(
    transaction: &(impl tokio_postgres::GenericClient + Sync),
    expected: &TableInfo,
    update: &TableDefinitionUpdate,
) -> Result<()> {
    let table_id = &expected.table_id;
    let locked = transaction
        .query_opt(
            "select domain, table_name, table_namespace, table_schema, \
             partitions, properties, table_schema_arrow_ipc_json_hash, \
             coalesce(nullif(pg_schema, ''), 'public') \
             from table_info where table_id = $1::TEXT for update",
            &[table_id],
        )
        .await?
        .ok_or_else(|| {
            LakeSoulMetaDataError::NotFound(format!("table {table_id} no longer exists"))
        })?;
    if TableIdentity::from_row(&locked) != TableIdentity::from_table_info(expected) {
        return Err(LakeSoulMetaDataError::CommitConflict(format!(
            "table {table_id} was redefined concurrently; retry the statement"
        )));
    }
    if let Some((schema, schema_ipc, schema_hash)) = &update.schema {
        transaction
            .execute(
                "update table_info set table_schema = $2::TEXT, \
                 table_schema_arrow_ipc = $3::BYTEA, \
                 table_schema_arrow_ipc_json_hash = $4::TEXT \
                 where table_id = $1::TEXT",
                &[table_id, schema, schema_ipc, schema_hash],
            )
            .await?;
    }
    if let Some(properties) = &update.properties {
        transaction
            .execute(
                "update table_info set properties = $2::JSON where table_id = $1::TEXT",
                &[table_id, properties],
            )
            .await?;
    }
    if let Some(new_schema) = &update.pg_schema {
        let old_schema: String = locked.get(7);
        if old_schema != *new_schema {
            if let Err(error) = transaction
                .execute(
                    "update table_info set pg_schema = $2::TEXT \
                     where table_id = $1::TEXT",
                    &[table_id, new_schema],
                )
                .await
            {
                if error.code().is_some_and(|code| code.code() == "23505") {
                    return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                        "relation \"{new_schema}.{}\" already exists",
                        expected.table_name
                    )));
                }
                return Err(error.into());
            }
            // `table_name_id` only lists public-schema relations for the
            // other engines; a move in or out of `public` updates it.
            let was_public = old_schema == "public";
            let now_public = new_schema == "public";
            if was_public && !now_public {
                transaction
                    .execute(
                        "delete from table_name_id where table_id = $1::TEXT",
                        &[table_id],
                    )
                    .await?;
            } else if !was_public
                && now_public
                && let Err(error) = transaction
                    .execute(
                        "insert into table_name_id \
                           (table_id, table_name, table_namespace, domain) \
                         values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT)",
                        &[
                            table_id,
                            &expected.table_name,
                            &expected.table_namespace,
                            &expected.domain,
                        ],
                    )
                    .await
            {
                if error.code().is_some_and(|code| code.code() == "23505") {
                    return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                        "relation \"{new_schema}.{}\" already exists",
                        expected.table_name
                    )));
                }
                return Err(error.into());
            }
        }
    }
    Ok(())
}

/// Validate and sort one transaction block's data commits.
fn validate_and_sort_data_commits(commits: &mut [TransactionTableCommit]) -> Result<()> {
    for commit in commits.iter() {
        let table_id = &commit.table_info.table_id;
        if commit.data_commits.is_empty() {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {table_id} has no staged data commits"
            )));
        }
        if commit
            .data_commits
            .iter()
            .any(|info| &info.table_id != table_id)
        {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "a staged commit for table {table_id} carries another table id"
            )));
        }
        if commit
            .data_commits
            .iter()
            .any(|info| info.commit_id.is_none())
        {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "a staged commit for table {table_id} has no commit id"
            )));
        }
    }
    // Use a stable lock order for publication-time acquisitions.
    // Explicit client transactions may already hold locks at this point.
    commits
        .sort_by(|left, right| left.table_info.table_id.cmp(&right.table_info.table_id));
    if commits
        .windows(2)
        .any(|pair| pair[0].table_info.table_id == pair[1].table_info.table_id)
    {
        return Err(LakeSoulMetaDataError::Internal(
            "a table appears twice in one transaction commit".to_string(),
        ));
    }
    Ok(())
}

/// Refuse a changeset whose DDL cannot be replayed in one transaction.
fn validate_metadata_changes(
    creates: &[TableInfo],
    alters: &[TableAlteration],
    drops: &[TableInfo],
    data: &[TransactionTableCommit],
) -> Result<()> {
    let mut create_ids = HashSet::new();
    let mut create_names = HashSet::new();
    for table in creates {
        if !create_ids.insert(table.table_id.as_str()) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {} is created twice in one transaction",
                table.table_id
            )));
        }
        let name = (table.table_namespace.as_str(), table.table_name.as_str());
        if !create_names.insert(name) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {}.{} is created twice in one transaction",
                table.table_namespace, table.table_name
            )));
        }
    }

    let mut altered_ids = HashSet::new();
    for alter in alters {
        let id = alter.expected.table_id.as_str();
        if create_ids.contains(id) || !altered_ids.insert(id) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {id} is altered through inconsistent plans in one transaction"
            )));
        }
    }

    let mut dropped_ids = HashSet::new();
    for table in drops {
        if create_ids.contains(table.table_id.as_str()) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {} is both created and dropped in one transaction",
                table.table_id
            )));
        }
        if !dropped_ids.insert(table.table_id.as_str()) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {} is dropped twice in one transaction",
                table.table_id
            )));
        }
    }

    for commit in data {
        let id = commit.table_info.table_id.as_str();
        if dropped_ids.contains(id) {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "table {id} has staged data but is dropped in the same transaction"
            )));
        }
    }
    Ok(())
}

/// Insert all `table_info`, `table_name_id` and `table_path_id` rows for one
/// new table inside the caller's transaction.
async fn insert_table_atomic_in_transaction(
    transaction: &(impl tokio_postgres::GenericClient + Sync),
    table: &TableInfo,
) -> Result<()> {
    let sql = "with inserted_name as (
            insert into table_name_id(table_id, table_name, table_namespace, domain)
            select $1::TEXT, $2::TEXT, $9::TEXT, $10::TEXT
            where coalesce(nullif($12::TEXT, ''), 'public') = 'public'
            returning table_id
        ), inserted_path as (
            insert into table_path_id(table_id, table_path, table_namespace, domain)
            select $1::TEXT, $3::TEXT, $9::TEXT, $10::TEXT from inserted_name
            union all
            select $1::TEXT, $3::TEXT, $9::TEXT, $10::TEXT
            where coalesce(nullif($12::TEXT, ''), 'public') <> 'public'
            returning table_id
        )
        insert into table_info(
            table_id, table_name, table_path, table_schema,
            table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash,
            properties, partitions, table_namespace, domain, creator,
            pg_schema)
        select $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::BYTEA, $6::TEXT,
               $7::JSON, $8::TEXT, $9::TEXT, $10::TEXT,
               coalesce(nullif($11::TEXT, ''), current_user),
               coalesce(nullif($12::TEXT, ''), 'public')
        from inserted_path";
    let properties: serde_json::Value = serde_json::from_str(&table.properties)?;
    let table_schema_arrow_ipc: Option<&[u8]> =
        (!table.table_schema_arrow_ipc.is_empty())
            .then_some(table.table_schema_arrow_ipc.as_slice());
    let table_schema_arrow_ipc_json_hash: Option<&str> =
        (!table.table_schema_arrow_ipc_json_hash.is_empty())
            .then_some(table.table_schema_arrow_ipc_json_hash.as_str());
    let inserted = match transaction
        .execute(
            sql,
            &[
                &table.table_id,
                &table.table_name,
                &table.table_path,
                &table.table_schema,
                &table_schema_arrow_ipc,
                &table_schema_arrow_ipc_json_hash,
                &properties,
                &table.partitions,
                &table.table_namespace,
                &table.domain,
                &table.creator,
                &table.pg_schema,
            ],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) if error.code().is_some_and(|code| code.code() == "23505") => {
            return Err(LakeSoulMetaDataError::CommitConflict(format!(
                "table {}.{} was created concurrently",
                table.table_namespace, table.table_name
            )));
        }
        Err(error) => return Err(error.into()),
    };
    match inserted {
        1 => Ok(()),
        0 => Err(LakeSoulMetaDataError::CommitConflict(format!(
            "table {}.{} was created concurrently",
            table.table_namespace, table.table_name
        ))),
        other => Err(LakeSoulMetaDataError::Internal(format!(
            "expected to insert one table, inserted {other}"
        ))),
    }
}

/// Remove every row of one table inside the caller's transaction, after
/// requiring the stored definition to still be `expected`.
async fn delete_table_by_table_id_cascade_in_transaction(
    transaction: &(impl tokio_postgres::GenericClient + Sync),
    expected: &TableInfo,
) -> Result<()> {
    let locked = transaction
        .query_opt(
            "select domain, table_name, table_namespace, table_schema, \
             partitions, properties, table_schema_arrow_ipc_json_hash \
             from table_info where table_id = $1::TEXT for update",
            &[&expected.table_id],
        )
        .await?
        .ok_or_else(|| {
            LakeSoulMetaDataError::NotFound(format!(
                "table {} no longer exists",
                expected.table_id
            ))
        })?;
    if TableIdentity::from_row(&locked) != TableIdentity::from_table_info(expected) {
        return Err(LakeSoulMetaDataError::CommitConflict(format!(
            "table {} was redefined concurrently; retry the transaction",
            expected.table_id
        )));
    }
    transaction
        .execute(
            "delete from table_name_id where table_id = $1::TEXT",
            &[&expected.table_id],
        )
        .await?;
    transaction
        .execute(
            "delete from table_path_id where table_id = $1::TEXT",
            &[&expected.table_id],
        )
        .await?;
    transaction
        .execute(
            "delete from partition_info where table_id = $1::TEXT",
            &[&expected.table_id],
        )
        .await?;
    transaction
        .execute(
            "delete from data_commit_info where table_id = $1::TEXT",
            &[&expected.table_id],
        )
        .await?;
    crate::index_catalog::clean_for_table_path(transaction, &expected.table_path).await?;
    transaction
        .execute(
            "delete from table_info where table_id = $1::TEXT and table_path = $2::TEXT",
            &[&expected.table_id, &expected.table_path],
        )
        .await?;
    Ok(())
}

/// Publish data commits inside the caller's transaction.
async fn commit_data_commits_in_transaction(
    transaction: &(impl tokio_postgres::GenericClient + Sync),
    commits: &[TransactionTableCommit],
    retry_append_race: bool,
) -> Result<Vec<String>> {
    if commits.is_empty() {
        return Ok(Vec::new());
    }
    let select_partition = transaction
        .prepare(
            "select version, snapshot from partition_info \
             where table_id = $1::TEXT and partition_desc = $2::TEXT \
             order by version desc limit 1",
        )
        .await?;
    let insert_partition = transaction
        .prepare(
            "insert into partition_info \
             (table_id, partition_desc, version, commit_op, snapshot, expression, domain) \
             values ($1::TEXT, $2::TEXT, $3::INT, $4::TEXT, $5::_UUID, $6::TEXT, $7::TEXT)",
        )
        .await?;
    let insert_data_commit = transaction
        .prepare(
            "insert into data_commit_info \
             (table_id, partition_desc, commit_id, file_ops, commit_op, timestamp, committed, domain) \
             values ($1::TEXT, $2::TEXT, $3::UUID, $4::_data_file_op, $5::TEXT, $6::BIGINT, TRUE, $7::TEXT)",
        )
        .await?;

    let mut domains = Vec::with_capacity(commits.len());
    for commit in commits {
        let table_info = &commit.table_info;
        let locked = transaction
            .query_opt(
                "select domain, table_name, table_namespace, table_schema, \
                 partitions, properties, table_schema_arrow_ipc_json_hash \
                 from table_info where table_id = $1::TEXT for share",
                &[&table_info.table_id],
            )
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {} no longer exists",
                    table_info.table_id
                ))
            })?;
        if TableIdentity::from_row(&locked) != TableIdentity::from_table_info(table_info)
        {
            return Err(LakeSoulMetaDataError::CommitConflict(format!(
                "table {} was redefined while the transaction was open; \
                 retry the transaction",
                table_info.table_id
            )));
        }
        domains.push(locked.get::<_, String>(0));
    }

    let mut commit_ids = Vec::new();
    for (commit, domain) in commits.iter().zip(&domains) {
        let table_id = &commit.table_info.table_id;
        let mut by_partition: BTreeMap<&str, Vec<&DataCommitInfo>> = BTreeMap::new();
        for data_commit in &commit.data_commits {
            by_partition
                .entry(data_commit.partition_desc.as_str())
                .or_default()
                .push(data_commit);
        }
        for (partition_desc, staged) in by_partition {
            let current = transaction
                .query_opt(&select_partition, &[table_id, &partition_desc])
                .await?;
            let current_version = current
                .as_ref()
                .map(|row| row.get::<_, i32>(0))
                .unwrap_or(-1);
            if let Some(expected) = &commit.expected {
                let expected_version = expected
                    .iter()
                    .find(|partition| partition.partition_desc == partition_desc)
                    .map(|partition| partition.version)
                    .unwrap_or(-1);
                if current_version != expected_version {
                    return Err(LakeSoulMetaDataError::InsertConflict {
                        table_id: table_id.clone(),
                        partition_desc: partition_desc.to_string(),
                        expected_version,
                        actual_version: current_version,
                    });
                }
            }
            let next_version = current_version.checked_add(1).ok_or_else(|| {
                LakeSoulMetaDataError::Internal(format!(
                    "partition version overflow on table {table_id} partition \
                     {partition_desc}"
                ))
            })?;
            let mut snapshot = current
                .map(|row| row.get::<_, Vec<uuid::Uuid>>(1))
                .unwrap_or_default();
            let mut partition_op = CommitOp::AppendCommit;
            let mut staged_ids = Vec::with_capacity(staged.len());
            for data_commit in &staged {
                let op = CommitOp::try_from(data_commit.commit_op).map_err(|_| {
                    LakeSoulMetaDataError::Internal(format!(
                        "unknown staged commit operation {} for {table_id}/{partition_desc}",
                        data_commit.commit_op
                    ))
                })?;
                let op = if op == CommitOp::UpdateCommit {
                    if commit.expected.is_none() {
                        return Err(LakeSoulMetaDataError::Internal(format!(
                            "rewrite of {table_id}/{partition_desc} requires an expected version"
                        )));
                    }
                    snapshot.clear();
                    partition_op = CommitOp::UpdateCommit;
                    CommitOp::UpdateCommit
                } else {
                    CommitOp::AppendCommit
                };
                let commit_id = data_commit.commit_id.expect("checked above");
                let commit_id = uuid::Uuid::from_u64_pair(commit_id.high, commit_id.low);
                snapshot.push(commit_id);
                staged_ids.push((commit_id, op));
            }
            if let Err(error) = transaction
                .execute(
                    &insert_partition,
                    &[
                        table_id,
                        &partition_desc,
                        &next_version,
                        &partition_op.as_str_name(),
                        &snapshot,
                        &"",
                        domain,
                    ],
                )
                .await
            {
                if error.code().is_some_and(|code| code.code() == "23505") {
                    if retry_append_race {
                        return Err(LakeSoulMetaDataError::InsertConflict {
                            table_id: table_id.clone(),
                            partition_desc: partition_desc.to_string(),
                            expected_version: current_version,
                            actual_version: next_version,
                        });
                    }
                    return Err(LakeSoulMetaDataError::CommitConflict(format!(
                        "lost the partition version race on table {table_id} \
                         partition {partition_desc} version {current_version}"
                    )));
                }
                return Err(error.into());
            }
            for (data_commit, (commit_id, op)) in staged.iter().zip(staged_ids) {
                let file_ops = data_commit
                    .file_ops
                    .iter()
                    .map(DataFileOp::from_proto_data_file_op)
                    .collect::<Result<Vec<_>>>()?;
                transaction
                    .execute(
                        &insert_data_commit,
                        &[
                            table_id,
                            &partition_desc,
                            &commit_id,
                            &file_ops,
                            &op.as_str_name(),
                            &data_commit.timestamp,
                            domain,
                        ],
                    )
                    .await?;
                commit_ids.push(commit_id.to_string());
            }
        }
    }
    Ok(commit_ids)
}

fn table_info_from_row(row: &tokio_postgres::Row) -> TableInfo {
    TableInfo {
        table_id: row.get(0),
        table_name: row.get(1),
        table_path: row.get(2),
        table_schema: row.get(3),
        table_schema_arrow_ipc: row.get::<_, Option<Vec<u8>>>(4).unwrap_or_default(),
        table_schema_arrow_ipc_json_hash: row
            .get::<_, Option<String>>(5)
            .unwrap_or_default(),
        properties: row.get::<_, serde_json::Value>(6).to_string(),
        partitions: row.get(7),
        table_namespace: row.get(8),
        domain: row.get(9),
        creator: row.get::<_, Option<String>>(10).unwrap_or_default(),
        pg_schema: row
            .get::<_, Option<String>>(11)
            .filter(|schema| !schema.is_empty())
            .filter(|schema| schema != crate::PUBLIC_PG_SCHEMA)
            .unwrap_or_default(),
    }
}

fn partition_info_from_row(
    row: &tokio_postgres::Row,
) -> Result<(PartitionInfo, Vec<uuid::Uuid>)> {
    let ids: Vec<uuid::Uuid> = row.get(4);
    let partition = PartitionInfo {
        table_id: row.get(0),
        partition_desc: row.get(1),
        version: row.get(2),
        commit_op: CommitOp::from_str_name(row.get(3)).ok_or_else(|| {
            LakeSoulMetaDataError::Internal("unknown partition commit_op".into())
        })? as i32,
        snapshot: ids
            .iter()
            .map(|id| {
                let (high, low) = id.as_u64_pair();
                entity::Uuid { high, low }
            })
            .collect(),
        timestamp: row.get(5),
        expression: row.get::<_, Option<String>>(6).unwrap_or_default(),
        domain: row.get(7),
        pinned: row.get(8),
    };
    Ok((partition, ids))
}

async fn load_commit_infos(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    partition_desc: &str,
    ids: &[uuid::Uuid],
) -> Result<Vec<DataCommitInfo>> {
    let commit_rows = tx
        .query(
            "select commit_id, file_ops, commit_op, timestamp, committed, domain, pinned \
             from data_commit_info where table_id = $1 and partition_desc = $2 \
                and commit_id = any($3) order by array_position($3, commit_id)",
            &[&table_id, &partition_desc, &ids],
        )
        .await?;
    if commit_rows.len() != ids.len() {
        return Err(LakeSoulMetaDataError::CommitConflict(format!(
            "partition snapshot '{table_id}'/{partition_desc} references missing data commits"
        )));
    }
    let mut commits = Vec::with_capacity(commit_rows.len());
    for row in commit_rows {
        let (high, low) = row.get::<_, uuid::Uuid>(0).as_u64_pair();
        commits.push(DataCommitInfo {
            table_id: table_id.to_string(),
            partition_desc: partition_desc.to_string(),
            commit_id: Some(entity::Uuid { high, low }),
            file_ops: row
                .get::<_, Vec<DataFileOp>>(1)
                .iter()
                .map(DataFileOp::as_proto_data_file_op)
                .collect::<Result<Vec<_>>>()?,
            commit_op: CommitOp::from_str_name(row.get(2)).ok_or_else(|| {
                LakeSoulMetaDataError::Internal("unknown data commit_op".into())
            })? as i32,
            timestamp: row.get(3),
            committed: row.get(4),
            domain: row.get(5),
            pinned: row.get(6),
        });
    }
    Ok(commits)
}

/// Match existing MOR file semantics: later deletes suppress earlier adds,
/// then restore partition snapshot commit order.
fn active_files_from_commits(
    commits: &[DataCommitInfo],
    partition: &PartitionInfo,
) -> Result<Vec<DataFileInfo>> {
    let mut deleted = HashSet::new();
    let mut active = Vec::new();
    for commit in commits.iter().rev() {
        for operation in commit.file_ops.iter().rev() {
            match operation.file_op() {
                entity::FileOp::Del => {
                    deleted.insert(&operation.path);
                }
                entity::FileOp::Add if !deleted.contains(&operation.path) => {
                    active.push(DataFileInfo::compose(commit, operation, partition)?);
                }
                entity::FileOp::Add => {}
            }
        }
    }
    active.reverse();
    Ok(active)
}

/// One coherent primary PostgreSQL view used for an entire batch request.
/// File paths are immutable snapshot inputs; before reading index objects,
/// acquire `IndexReadLeaseGuard` for the exact `index_views` commit IDs.
#[derive(Debug, Clone)]
pub struct VectorBatchMetadata {
    pub table_info: TableInfo,
    pub partitions: Vec<PartitionInfo>,
    pub data_files: Vec<DataFileInfo>,
    pub index_views: HashMap<
        String,
        crate::index_catalog::IndexCommitView<crate::index_catalog::VectorSegmentEntry>,
    >,
}

/// Lightweight head of one vector batch snapshot.
///
/// The native batch path prepares a full snapshot (data file list, index
/// segment descriptors, read leases) before it can answer a search. Re-reading
/// that heavy metadata on every query makes the per-query cost grow with the
/// number of data commits a long upsert stream has produced. This compact view
/// is the cache key: partitions, per-shard commit identities and the vector
/// index epoch decide whether a previously prepared snapshot is still current.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorBatchHeads {
    pub table_id: String,
    pub table_path: String,
    pub schema_identity: String,
    pub epoch: i64,
    pub available: bool,
    pub partitions: Vec<(String, i32)>,
    pub shards: std::collections::BTreeMap<String, VectorBatchShardHead>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorBatchShardHead {
    pub commit_id: i64,
    pub generation: u64,
    pub version: u64,
    pub mutation_head: Option<String>,
    pub mutation_records: u32,
}

/// Observable result of a metadata commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitOutcome {
    /// At least one new partition version was published.
    Committed,
    /// The requested data commits were already published.
    AlreadyCommitted,
    /// A concurrent update or compaction made this publication obsolete.
    Superseded,
}

/// One table's staged writes in a transaction block.
///
/// The front end builds it from the writes its `COMMIT` is about to publish;
/// [`MetaDataClient::commit_transaction`] publishes every table it holds in one
/// PostgreSQL transaction.
#[derive(Debug, Clone)]
pub struct TransactionTableCommit {
    /// The definition the statements were analysed against.
    pub table_info: TableInfo,
    /// The staged commits to publish, in statement order. Each one carries its
    /// own partition, commit id and file operations.
    /// A rewrite uses `UpdateCommit`, replaces the partition snapshot, and
    /// retains any later appends in the same block.
    pub data_commits: Vec<DataCommitInfo>,
    /// The partition versions the statements were validated against.
    ///
    /// `None` for an append-only write: its file set is disjoint from every
    /// other writer's, so no version can conflict. `Some` means every partition
    /// this commit touches must still have exactly the version listed, and a
    /// partition that is not listed must not exist yet.
    pub expected: Option<Vec<PartitionInfo>>,
}

/// One table's definition change in a metadata transaction.
///
/// `expected` is the definition the change was computed from; the commit
/// re-reads the row under its `table_info` lock and refuses to publish if it
/// changed. `update` carries the new schema and/or properties.
#[derive(Debug, Clone)]
pub struct TableAlteration {
    pub expected: TableInfo,
    pub update: TableDefinitionUpdate,
}

/// One PostgreSQL view definition stored in `pg.views`.
#[derive(Debug, Clone)]
pub struct PgViewInfo {
    pub view_id: String,
    pub view_namespace: String,
    pub view_schema: String,
    pub view_name: String,
    pub definition: String,
    pub table_schema: String,
    pub table_schema_arrow_ipc: Vec<u8>,
    pub table_schema_arrow_ipc_json_hash: String,
    pub domain: String,
    pub creator: String,
}

/// One view change applied inside the metadata transaction.
#[derive(Debug, Clone)]
pub enum PgViewChange {
    /// Create a new view, or a view definition that did not exist before.
    Create(PgViewInfo),
    /// Replace the definition and schema of an existing view.
    Replace(PgViewInfo),
    /// Rename a view, preserving its definition and schema.
    Rename { view_id: String, new_name: String },
    /// Transfer view ownership without touching its definition.
    SetOwner { view_id: String, creator: String },
    /// Move a view to another PostgreSQL schema (`ALTER TABLE ... SET SCHEMA`).
    SetSchema { view_id: String, new_schema: String },
    /// Drop a view by id.
    Drop { view_id: String },
}

/// One PostgreSQL-only schema change staged in a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgSchemaChange {
    /// Register the schema. `if_not_exists` mirrors the SQL so a concurrent
    /// create can remain a no-op instead of failing the commit.
    Create {
        namespace: String,
        schema: String,
        /// Connection user that owns the schema.
        creator: String,
        /// Domain the creator belongs to; schema DDL is restricted to it.
        domain: String,
        /// The comment stored with the schema, when the create and its
        /// `COMMENT ON SCHEMA` are published together.
        comment: Option<String>,
        if_not_exists: bool,
    },
    /// Remove the schema registration after all contained tables and views
    /// have been dropped. The metadata transaction re-checks emptiness so a
    /// concurrent create cannot be orphaned.
    Drop {
        namespace: String,
        schema: String,
        if_exists: bool,
    },
    /// Rename the schema and every table and view that lives in it.
    ///
    /// The metadata transaction updates `pg.schemas`, `table_info.pg_schema`
    /// and `pg.views.view_schema` together, so a peer cannot observe a table
    /// in the old schema after the rename commits.
    Rename {
        namespace: String,
        schema: String,
        new_schema: String,
    },
    /// Transfer schema ownership without touching its tables or views.
    SetOwner {
        namespace: String,
        schema: String,
        creator: String,
    },
    /// Set or clear the schema comment (`None` means `IS NULL`).
    SetComment {
        namespace: String,
        schema: String,
        comment: Option<String>,
    },
}

/// One namespace comment staged in a block. `public` is an implicit schema,
/// so `COMMENT ON SCHEMA public` is stored on the namespace row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceCommentChange {
    pub namespace: String,
    pub comment: Option<String>,
}

/// The owner, domain and comment of one PostgreSQL-only schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgSchemaInfo {
    pub schema: String,
    pub creator: String,
    pub domain: String,
    pub comment: Option<String>,
}

/// Everything one PostgreSQL transaction block publishes at `COMMIT`.
///
/// Can be applied on a fresh connection or on a client transaction's
/// connection that already holds table identity locks.
#[derive(Debug, Clone, Default)]
pub struct MetadataChangeSet {
    /// Tables created in the block, in statement order.
    pub creates: Vec<TableInfo>,
    /// Definitions changed in the block.
    pub alters: Vec<TableAlteration>,
    /// Tables dropped in the block.
    pub drops: Vec<TableInfo>,
    /// Staged data commits, already grouped per table.
    pub data: Vec<TransactionTableCommit>,
    /// View DDL staged in the block, in statement order.
    pub views: Vec<PgViewChange>,
    /// PostgreSQL-only schema DDL staged in the block.
    pub schemas: Vec<PgSchemaChange>,
    /// Namespace comments staged in the block (the implicit `public` schema).
    pub namespace_comments: Vec<NamespaceCommentChange>,
}

impl MetadataChangeSet {
    pub(crate) fn is_empty(&self) -> bool {
        self.creates.is_empty()
            && self.alters.is_empty()
            && self.drops.is_empty()
            && self.data.is_empty()
            && self.views.is_empty()
            && self.schemas.is_empty()
            && self.namespace_comments.is_empty()
    }
}

/// One table's partitions in a `TRUNCATE`.
///
/// `TRUNCATE` publishes an empty snapshot for every selected partition. The
/// definition is re-checked under the table row lock, so a concurrent DROP or
/// `ALTER` cannot be truncated through a stale view.
#[derive(Debug, Clone)]
pub struct TruncateTarget {
    /// The definition the statement was analysed against.
    pub table_info: TableInfo,
    /// Partitions to clear. An empty list is a no-op.
    pub partitions: Vec<PartitionInfo>,
}

/// A new definition for one table, published by
/// [`MetaDataClient::alter_table_definition`]. Fields left `None` keep their
/// stored value.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableDefinitionUpdate {
    /// The new schema as `(table_schema, table_schema_arrow_ipc,
    /// table_schema_arrow_ipc_json_hash)`, i.e. what
    /// `lakesoul_common::ser::arrow_java::schema_to_metadata_parts` returns:
    /// the Arrow-Java JSON every engine reads plus the IPC fast path for Rust
    /// readers, kept consistent through the hash.
    pub schema: Option<(String, Vec<u8>, String)>,
    /// The new `properties` JSON object.
    pub properties: Option<serde_json::Value>,
    /// The new PostgreSQL schema (`ALTER TABLE ... SET SCHEMA`).
    pub pg_schema: Option<String>,
}

impl TableDefinitionUpdate {
    /// Whether the update changes nothing.
    pub fn is_empty(&self) -> bool {
        self.schema.is_none() && self.properties.is_none() && self.pg_schema.is_none()
    }
}

/// The changelog of one partition over the version window
/// `(from_version_exclusive, to_version_inclusive]`.
///
/// The window is expressed in partition versions, not wall-clock time, so that
/// same-millisecond commits cannot be skipped or read twice. See
/// [`MetaDataClient::get_partition_changelog`] for the exact file semantics.
#[derive(Debug, Clone, Default)]
pub struct PartitionChangelog {
    /// The partition this changelog belongs to.
    pub partition_desc: String,
    /// Files added by append/merge commits in commit order.
    ///
    /// Compaction output files are excluded (compaction is not changelog) and
    /// `del` operations only suppress an earlier `add` of the same path.
    pub added_files: Vec<DataFileInfo>,
    /// Whether the partition was dropped by a delete commit inside the window.
    pub partition_deleted: bool,
    /// Whether the window contains an update commit, or the baseline snapshot is
    /// missing; the caller must rebuild the partition from a snapshot instead of
    /// applying `added_files` (which is empty in that case).
    pub requires_rebuild: bool,
    /// The last version included in the window. Equals the requested lower bound
    /// when the window is empty.
    pub to_version: i64,
    /// The `partition_info.timestamp` of `to_version`, or of the baseline when
    /// the window is empty.
    pub to_timestamp: i64,
}

/// The changelog of one or several partitions of a table, as returned by
/// [`MetaDataClient::get_incremental_files`].
#[derive(Debug, Clone, Default)]
pub struct IncrementalWindow {
    /// Per-partition changelogs, ordered by `partition_desc` for table-wide reads.
    pub partitions: Vec<PartitionChangelog>,
    /// All added files of `partitions`, flattened in the same order.
    pub added_files: Vec<DataFileInfo>,
    /// Partitions dropped by a delete commit inside the window.
    pub deleted_partitions: Vec<String>,
    /// Whether any partition requires a rebuild.
    pub requires_rebuild: bool,
}

impl IncrementalWindow {
    fn from_partitions(partitions: Vec<PartitionChangelog>) -> Self {
        let added_files = partitions
            .iter()
            .flat_map(|partition| partition.added_files.iter().cloned())
            .collect();
        let deleted_partitions = partitions
            .iter()
            .filter(|partition| partition.partition_deleted)
            .map(|partition| partition.partition_desc.clone())
            .collect();
        let requires_rebuild = partitions
            .iter()
            .any(|partition| partition.requires_rebuild);
        Self {
            partitions,
            added_files,
            deleted_partitions,
            requires_rebuild,
        }
    }
}

pub const PRIMARY_URL_PROP_KEY: &str = "lakesoul.pg.url=";
pub const PRIMARY_URL_ENV_KEY: &str = "LAKESOUL_PG_URL";
pub const SECONDARY_URL_PROP_KEY: &str = "lakesoul.pg.secondary.url=";
pub const SECONDARY_URL_ENV_KEY: &str = "LAKESOUL_PG_SECONDARY_URL";

const DEFAULT_PG_URL: &str =
    "jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified";
const DEFAULT_PG_USERNAME: &str = "lakesoul_test";
const DEFAULT_PG_PASSWORD: &str = "lakesoul_test";

/// Maximum number of commit attempts when concurrent writers touch the same
/// partition (mirrors `DBConfig.MAX_COMMIT_ATTEMPTS`).
const MAX_COMMIT_ATTEMPTS: usize = 5;

/// Whether a PostgreSQL error is a retryable concurrency conflict
/// (`serialization failure` / `deadlock detected`). The docker-compose test
/// environment runs `serializable`, where concurrent commits abort each
/// other's statements.
fn is_retryable_conflict(error: &LakeSoulMetaDataError) -> bool {
    let code = match error {
        LakeSoulMetaDataError::PostgresError(error) => error.code(),
        _ => None,
    };
    matches!(
        code,
        Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE)
            | Some(&tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED)
    )
}

/// Exponential backoff with jitter for one commit retry attempt.
async fn commit_backoff(attempt: usize) {
    let base = 1u64 << (attempt as u32).min(5);
    let jitter = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or_default()
        % (base + 1);
    tokio::time::sleep(std::time::Duration::from_millis(base + jitter)).await;
}

fn secondary_url_not_found() -> LakeSoulMetaDataError {
    LakeSoulMetaDataError::NotFound("Secondary url not found".to_string())
}

fn parse_pg_config(
    pg_url: &str,
    username: &str,
    password: &str,
) -> Result<String, LakeSoulMetaDataError> {
    let pg_url = pg_url.strip_prefix("jdbc:").ok_or_else(|| {
        LakeSoulMetaDataError::Internal(
            "PostgreSQL URL must start with jdbc:".to_string(),
        )
    })?;
    let url = Url::parse(pg_url)?;
    let database = url.path().trim_start_matches('/');
    if database.is_empty() {
        return Err(LakeSoulMetaDataError::Internal(
            "url database name missing".to_string(),
        ));
    }
    Ok(format!(
        "host={} port={} dbname={} user={} password={}",
        url.host_str()
            .ok_or_else(|| LakeSoulMetaDataError::Internal(
                "url host missing".to_string()
            ))?,
        url.port().ok_or_else(|| LakeSoulMetaDataError::Internal(
            "url port missing".to_string()
        ))?,
        database,
        username,
        password
    ))
}

fn pg_config_from_properties(
    config: &str,
    url_prop: &str,
    url_env: &str,
) -> Result<String, LakeSoulMetaDataError> {
    let config_map = config
        .lines()
        .filter_map(|property| {
            property.find('=').map(|index| property.split_at(index + 1))
        })
        .collect::<HashMap<_, _>>();
    let pg_url = match config_map
        .get(url_prop)
        .copied()
        .filter(|value| !value.trim().is_empty())
    {
        Some(value) => value,
        None if url_env == SECONDARY_URL_ENV_KEY => return Err(secondary_url_not_found()),
        None => DEFAULT_PG_URL,
    };
    parse_pg_config(
        pg_url,
        config_map
            .get("lakesoul.pg.username=")
            .copied()
            .unwrap_or(DEFAULT_PG_USERNAME),
        config_map
            .get("lakesoul.pg.password=")
            .copied()
            .unwrap_or(DEFAULT_PG_PASSWORD),
    )
}

/// Generate a PostgreSQL connection config from LakeSoul properties and environment variables.
pub fn pg_config_from_env(
    url_prop: &str,
    url_env: &str,
) -> Result<String, LakeSoulMetaDataError> {
    if let Ok(config_path) = std::env::var("lakesoul_home") {
        trace!("get config from lakesoul_home: {}", config_path);
        let config = fs::read_to_string(&config_path)
            .unwrap_or_else(|_| panic!("Fails at reading a config file {}", config_path));
        return pg_config_from_properties(&config, url_prop, url_env);
    }
    if let Ok(pg_url) = std::env::var(url_env) {
        if pg_url.trim().is_empty() && url_env == SECONDARY_URL_ENV_KEY {
            return Err(secondary_url_not_found());
        }
        trace!("get config from env {}={}", url_env, pg_url);
        return parse_pg_config(
            &pg_url,
            &env::var("LAKESOUL_PG_USERNAME")
                .unwrap_or_else(|_| DEFAULT_PG_USERNAME.to_string()),
            &env::var("LAKESOUL_PG_PASSWORD")
                .unwrap_or_else(|_| DEFAULT_PG_PASSWORD.to_string()),
        );
    }
    if url_env == SECONDARY_URL_ENV_KEY {
        Err(secondary_url_not_found())
    } else {
        parse_pg_config(DEFAULT_PG_URL, DEFAULT_PG_USERNAME, DEFAULT_PG_PASSWORD)
    }
}

/// The client secret ([`MetaDataClient::get_client_secret`]) of a metadata
/// connection config: derived from its user and password alone, so a token
/// can be signed or checked without connecting to the metadata database.
pub fn client_secret_from_config(config: &str) -> Result<String> {
    let config = config.parse::<Config>()?;
    let user = config.get_user().ok_or_else(|| {
        LakeSoulMetaDataError::NotFound(
            "the metadata connection config has no user".to_string(),
        )
    })?;
    let password = config.get_password().ok_or_else(|| {
        LakeSoulMetaDataError::NotFound(
            "the metadata connection config has no password".to_string(),
        )
    })?;
    Ok(format!(
        "{:x}",
        md5::compute(
            format!("!@{}#${}&*", user, String::from_utf8_lossy(password)).as_bytes()
        )
    ))
}

/// [`client_secret_from_config`] of the primary metadata config that
/// [`MetaDataClient::from_env`] would connect with, without connecting.
pub fn client_secret_from_env() -> Result<String> {
    client_secret_from_config(&pg_config_from_env(
        PRIMARY_URL_PROP_KEY,
        PRIMARY_URL_ENV_KEY,
    )?)
}

fn table_log_summary(table_info: &TableInfo) -> String {
    // `TableInfo::properties` is deliberately omitted: table properties can carry
    // object store credentials.
    // Debug formatting escapes control characters in the retained fields, keeping
    // each diagnostic record on a single line.
    format!(
        "table_id={:?}, table_namespace={:?}, table_name={:?}, table_path={:?}",
        table_info.table_id,
        table_info.table_namespace,
        table_info.table_name,
        table_info.table_path
    )
}

impl MetaDataClient {
    pub async fn from_env() -> Result<Self> {
        let config = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
        let secondary_config =
            match pg_config_from_env(SECONDARY_URL_PROP_KEY, SECONDARY_URL_ENV_KEY) {
                Ok(config) => Some(config),
                Err(LakeSoulMetaDataError::NotFound(_)) => None,
                Err(error) => return Err(error),
            };
        Self::from_config(config, secondary_config).await
    }

    pub async fn from_config(
        config: String,
        secondary_config: Option<String>,
    ) -> Result<Self> {
        Self::from_config_and_max_retry(config, secondary_config, 3).await
    }

    /// Wrap one pooled PostgreSQL connection as a metadata client.
    ///
    /// The FFI boundary needs the coordinator around a client pointer that was
    /// created as a pooled PostgreSQL client by `create_tokio_postgres_client`.
    pub fn from_pooled(pooled: PooledClient) -> Self {
        Self {
            client: Arc::new(Mutex::new(pooled)),
            max_retry: MAX_COMMIT_ATTEMPTS,
            secret: String::new(),
            commit_locks: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    #[instrument]
    pub async fn from_config_and_max_retry(
        config: String,
        secondary_config: Option<String>,
        max_retry: usize,
    ) -> Result<Self> {
        let secret = client_secret_from_config(&config)?;
        let client = Arc::new(Mutex::new(
            create_connection(config, secondary_config).await?,
        ));
        Ok(Self {
            client,
            max_retry,
            secret,
            commit_locks: Arc::new(std::sync::Mutex::new(HashMap::new())),
        })
    }

    /// Share the existing primary pool, bypassing read replicas for write checks.
    pub async fn primary_only(&self) -> Self {
        Self {
            client: Arc::new(Mutex::new(self.client.lock().await.primary_only())),
            max_retry: self.max_retry,
            secret: self.secret.clone(),
            commit_locks: Arc::clone(&self.commit_locks),
        }
    }

    /// The shared connection pool backing this client.
    pub fn pooled_client(&self) -> Arc<Mutex<PooledClient>> {
        self.client.clone()
    }

    /// The configured retry budget.
    pub(crate) fn max_retry(&self) -> usize {
        self.max_retry
    }

    pub async fn create_namespace(&self, namespace: Namespace) -> Result<()> {
        self.insert_namespace(&namespace).await?;
        Ok(())
    }

    /// Atomically creates all metadata rows for a table.
    pub fn create_table<'a>(
        &'a self,
        table_info: TableInfo,
    ) -> BoxFuture<'a, Result<()>> {
        let future: BoxFuture<'a, Result<()>> =
            Box::pin(Self::create_table_impl(self, table_info));
        future
    }

    async fn create_table_impl(&self, table_info: TableInfo) -> Result<()> {
        info!("create_table: {}", table_log_summary(&table_info));
        let inserted = self.insert_table_atomic(&table_info, false).await?;
        if inserted != 1 {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "expected to insert one table, inserted {inserted}"
            )));
        }
        Ok(())
    }

    /// Atomically creates a table, or returns `false` when its name already exists.
    ///
    /// PostgreSQL's unique constraint on `(table_name, table_namespace)` is the
    /// arbiter, so concurrent callers cannot both decide to create the table.
    pub fn create_table_if_not_exists<'a>(
        &'a self,
        table_info: TableInfo,
    ) -> BoxFuture<'a, Result<bool>> {
        let future: BoxFuture<'a, Result<bool>> =
            Box::pin(Self::create_table_if_not_exists_impl(self, table_info));
        future
    }

    async fn create_table_if_not_exists_impl(
        &self,
        table_info: TableInfo,
    ) -> Result<bool> {
        info!(
            "create_table_if_not_exists: {}",
            table_log_summary(&table_info)
        );
        match self.insert_table_atomic(&table_info, true).await? {
            0 => Ok(false),
            1 => Ok(true),
            inserted => Err(LakeSoulMetaDataError::Internal(format!(
                "expected to insert at most one table, inserted {inserted}"
            ))),
        }
    }

    pub async fn delete_namespace_by_namespace(&self, namespace: &str) -> Result<()> {
        debug!("delete namespace {}", namespace);
        self.execute_update(
            DaoType::DeleteNamespaceByNamespace as i32,
            [namespace].join(PARAM_DELIM),
        )
        .await?;
        Ok(())
    }

    pub async fn delete_table_by_table_info_cascade(
        &self,
        table_info: &TableInfo,
    ) -> Result<()> {
        // Vector-index control-plane rows have no FK to table_info.  Clean
        // them here so dropping and recreating a table at the same path does
        // not inherit old shards or drop tombstones.  The metadata database
        // closes the table path's GC-registry rows in the same transaction
        // through the owner-owned SECURITY DEFINER delete triggers on
        // table_info / partition_info, so tenant DDL needs no registry
        // privileges.  Object files are left to the table-directory cleanup /
        // maintenance path (the same lifecycle as native data files).
        // text_maintenance_queue has ON DELETE CASCADE from table_info, so the
        // table_info delete below also removes queued text targets.
        let catalog = self.vector_index_catalog();
        for prefix in catalog.list_shards_under(&table_info.table_path).await? {
            let _ = catalog.delete_shard(&prefix).await?;
        }
        for prefix in catalog.list_dropped_under(&table_info.table_path).await? {
            let _ = catalog.clear_dropped(&prefix).await?;
        }
        self.delete_table_by_table_id_cascade(
            table_info.table_id.as_str(),
            table_info.table_path.as_str(),
        )
        .await
    }

    pub async fn drop_table(&self, table_name: &str, namespace: &str) -> Result<()> {
        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "not found {} in namespace {}",
                    table_name, namespace
                ))
            })?;
        self.delete_table_by_table_info_cascade(&table_info).await?;
        Ok(())
    }

    /// Remove every metadata row of one table in a single transaction.
    ///
    /// The `table_info` row is locked `for update` before anything is deleted,
    /// so publication transactions (which hold it `for share`, see
    /// [`Self::commit_update`] and [`Self::commit_insert_only`]) serialize with
    /// the drop: either the drop commits first and a later publication finds no
    /// row (and publishes nothing), or the publication commits first and this
    /// transaction removes the rows it added. Writing the five deletes as
    /// separate transactions would let a publication slip between them and
    /// leave orphan partition/data-commit rows.
    pub async fn delete_table_by_table_id_cascade(
        &self,
        table_id: &str,
        table_path: &str,
    ) -> Result<()> {
        self.delete_table_by_table_id_cascade_if_exists(table_id, table_path)
            .await
            .map(|_| ())
    }

    /// Return whether this exact table identity was deleted. An absent old ID
    /// must not trigger path-based cleanup of a replacement table's indexes.
    pub async fn delete_table_by_table_id_cascade_if_exists(
        &self,
        table_id: &str,
        table_path: &str,
    ) -> Result<bool> {
        let guard = self.client.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        if transaction.query_opt(
            "select 1 from table_info where table_id = $1::TEXT and table_path = $2::TEXT for update",
            &[&table_id, &table_path],
        ).await?.is_none() {
            transaction.rollback().await?;
            return Ok(false);
        }
        transaction
            .execute(
                "delete from table_name_id where table_id = $1::TEXT",
                &[&table_id],
            )
            .await?;
        transaction
            .execute(
                "delete from table_path_id where table_id = $1::TEXT",
                &[&table_id],
            )
            .await?;
        transaction
            .execute(
                "delete from partition_info where table_id = $1::TEXT",
                &[&table_id],
            )
            .await?;
        transaction
            .execute(
                "delete from data_commit_info where table_id = $1::TEXT",
                &[&table_id],
            )
            .await?;
        crate::index_catalog::clean_for_table_path(&transaction, table_path).await?;
        transaction
            .execute(
                "delete from table_info where table_id = $1::TEXT and table_path = $2::TEXT",
                &[&table_id, &table_path],
            )
            .await?;
        transaction.commit().await?;
        Ok(true)
    }

    /// Reclaim one page of stale staged `data_commit_info` rows.
    ///
    /// Only unpublished, unpinned rows older than `cutoff_ms` that no
    /// partition snapshot references are selected. Non-shadow calls delete
    /// them and queue their added files for physical discard in one
    /// transaction; rows locked by active publishers are skipped.
    pub async fn sweep_stale_staged_commits(
        &self,
        cutoff_ms: i64,
        limit: usize,
        shadow: bool,
    ) -> Result<crate::staged_cleanup::StaleStagedSweepReport> {
        let pool = self.client.lock().await.clone();
        let mut connection = pool.get(QueryType::RW).await?;
        crate::staged_cleanup::sweep_page(&mut connection, cutoff_ms, limit, shadow).await
    }

    pub async fn delete_table_path_id_by_table_id(&self, table_id: &str) -> Result<i32> {
        self.execute_update(
            DaoType::DeleteTablePathIdByTableId as i32,
            [table_id].join(PARAM_DELIM),
        )
        .await
    }

    pub async fn delete_table_name_id_by_table_id(&self, table_id: &str) -> Result<i32> {
        self.execute_update(
            DaoType::DeleteTableNameIdByTableId as i32,
            [table_id].join(PARAM_DELIM),
        )
        .await
    }

    pub async fn delete_partition_info_by_table_id(&self, table_id: &str) -> Result<i32> {
        self.execute_update(
            DaoType::DeletePartitionInfoByTableId as i32,
            [table_id].join(PARAM_DELIM),
        )
        .await
    }
    pub async fn delete_data_commit_info_by_table_id(
        &self,
        table_id: &str,
    ) -> Result<i32> {
        self.execute_update(
            DaoType::DeleteDataCommitInfoByTableId as i32,
            [table_id].join(PARAM_DELIM),
        )
        .await
    }

    /// Delete staged, unpublished data commits owned by one writer.
    ///
    /// A definite publication failure can leave rows inserted by
    /// [`Self::commit_data_commit_infos`] with `committed=false`; readers
    /// cannot see them, but partition TTL cleanup defers the partition while
    /// they exist. Only rows that are still uncommitted and unpinned are
    /// removed, so a commit that concurrently became visible is never deleted.
    pub async fn delete_staged_data_commit_infos(
        &self,
        table_id: &str,
        commits: &[(String, uuid::Uuid)],
    ) -> Result<u64> {
        if commits.is_empty() {
            return Ok(0);
        }
        let guard = self.client.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        let statement = transaction
            .prepare(
                "delete from data_commit_info \
                 where table_id = $1::TEXT and partition_desc = $2::TEXT \
                   and commit_id = $3::UUID and committed is not true \
                   and pinned is not true",
            )
            .await?;
        let mut deleted = 0u64;
        for (partition_desc, commit_id) in commits {
            deleted += transaction
                .execute(&statement, &[&table_id, partition_desc, commit_id])
                .await?;
        }
        transaction.commit().await?;
        Ok(deleted)
    }

    pub async fn delete_table_info_by_id_and_path(
        &self,
        id: &str,
        path: &str,
    ) -> Result<i32> {
        self.execute_update(
            DaoType::DeleteTableInfoByIdAndPath as i32,
            [id, path].join(PARAM_DELIM),
        )
        .await
    }

    async fn execute_insert(&self, insert_type: i32, wrapper: JniWrapper) -> Result<i32> {
        for times in 0..self.max_retry as i64 {
            let mut pool = self.client.lock().await.clone();
            match execute_insert(&mut pool, insert_type, wrapper.clone()).await {
                Ok(count) => return Ok(count),
                Err(_) if times < self.max_retry as i64 - 1 => continue,
                Err(e) => return Err(e),
            };
        }
        Err(LakeSoulMetaDataError::Internal("unreachable".to_string()))
    }

    async fn execute_update(
        &self,
        update_type: i32,
        joined_string: String,
    ) -> Result<i32> {
        for times in 0..self.max_retry as i64 {
            let mut pool = self.client.lock().await.clone();
            match execute_update(&mut pool, update_type, joined_string.clone()).await {
                Ok(count) => return Ok(count),
                Err(_) if times < self.max_retry as i64 - 1 => continue,
                Err(e) => return Err(e),
            };
        }
        Err(LakeSoulMetaDataError::Internal("unreachable".to_string()))
    }

    pub async fn execute_query_raw(
        &self,
        query_type: i32,
        joined_string: String,
    ) -> Result<Vec<u8>> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        for times in 0..self.max_retry as i64 {
            let t_lock = std::time::Instant::now();
            let pool = self.client.lock().await.clone();
            let lock_ms = t_lock.elapsed().as_secs_f64() * 1000.0;
            let t_query = std::time::Instant::now();
            let executed = execute_query(&pool, query_type, joined_string.clone()).await;
            if profile {
                tracing::debug!(
                    lock_ms,
                    query_ms = t_query.elapsed().as_secs_f64() * 1000.0,
                    dao_type = query_type,
                    "metadata client query split"
                );
            }
            match executed {
                Ok(encoded) => {
                    return Ok(encoded);
                }
                Err(_) if times < self.max_retry as i64 - 1 => continue,
                Err(e) => return Err(e),
            };
        }
        Err(LakeSoulMetaDataError::Internal("unreachable".to_string()))
    }

    pub async fn execute_query(
        &self,
        query_type: i32,
        joined_string: String,
    ) -> Result<JniWrapper> {
        let bytes = self.execute_query_raw(query_type, joined_string).await?;
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_decode = std::time::Instant::now();
        let decoded = JniWrapper::decode(prost::bytes::Bytes::from(bytes))?;
        if profile {
            tracing::debug!(
                decode_ms = t_decode.elapsed().as_secs_f64() * 1000.0,
                dao_type = query_type,
                "metadata client decode split"
            );
        }
        Ok(decoded)
    }

    pub async fn execute_update_raw(
        &self,
        update_type: i32,
        joined_string: String,
    ) -> Result<i32> {
        for times in 0..self.max_retry as i64 {
            let mut pool = self.client.lock().await.clone();
            match execute_update(&mut pool, update_type, joined_string.clone()).await {
                Ok(count) => return Ok(count),
                Err(_) if times < self.max_retry as i64 - 1 => continue,
                Err(e) => return Err(e),
            };
        }
        Err(LakeSoulMetaDataError::Internal("unreachable".to_string()))
    }

    async fn insert_namespace(&self, namespace: &Namespace) -> Result<i32> {
        self.execute_insert(
            DaoType::InsertNamespace as i32,
            JniWrapper {
                namespace: vec![namespace.clone()],
                ..Default::default()
            },
        )
        .await
    }

    async fn insert_table_atomic(
        &self,
        table_info: &TableInfo,
        if_not_exists: bool,
    ) -> Result<i32> {
        let dao_type = if if_not_exists {
            DaoType::InsertTableIfNotExistsAtomic
        } else {
            DaoType::InsertTableAtomic
        };
        self.execute_insert(
            dao_type as i32,
            JniWrapper {
                table_info: vec![table_info.clone()],
                ..Default::default()
            },
        )
        .await
    }

    async fn insert_table_name_id(&self, table_name_id: &TableNameId) -> Result<i32> {
        self.execute_insert(
            DaoType::InsertTableNameId as i32,
            JniWrapper {
                table_name_id: vec![table_name_id.clone()],
                ..Default::default()
            },
        )
        .await
    }

    /// Insert one data commit row without publishing it, so a later
    /// `commit_data` marks it committed during publication.
    ///
    /// The insert takes the domain from `table_info`. The foreign key
    /// serializes staging with cascade DROP and prevents orphan commit rows.
    pub async fn insert_data_commit_info(
        &self,
        data_commit_info: &DataCommitInfo,
    ) -> Result<i32> {
        self.execute_insert(
            DaoType::InsertDataCommitInfo as i32,
            JniWrapper {
                data_commit_info: vec![data_commit_info.clone()],
                ..Default::default()
            },
        )
        .await
    }

    async fn transaction_insert_partition_info(
        &self,
        partitions: Vec<entity::PartitionCommitEntry>,
    ) -> Result<i32> {
        let expected_count = partitions.len();
        if expected_count == 0 {
            return Ok(0);
        }
        let inserted_count = self
            .execute_insert(
                DaoType::TransactionInsertPartitionInfo as i32,
                JniWrapper {
                    partition_info_commit: Some(entity::PartitionInfoCommit {
                        partitions,
                    }),
                    ..Default::default()
                },
            )
            .await?;
        if inserted_count as usize != expected_count {
            // A concurrent publication raced this one; the coordinator rebuilds
            // from the latest partition heads and retries.
            return Err(LakeSoulMetaDataError::CommitConflict(format!(
                "expected to publish {expected_count} partitions, published {inserted_count}"
            )));
        }
        Ok(inserted_count)
    }

    async fn transaction_insert_data_commit_info(
        &self,
        data_commit_info_list: Vec<DataCommitInfo>,
    ) -> Result<i32> {
        let expected_count = data_commit_info_list.len();
        let inserted_count = self
            .execute_insert(
                DaoType::TransactionInsertDataCommitInfo as i32,
                JniWrapper {
                    data_commit_info: data_commit_info_list,
                    ..Default::default()
                },
            )
            .await?;
        if inserted_count as usize != expected_count {
            return Err(LakeSoulMetaDataError::Internal(format!(
                "expected to insert {expected_count} data commits, inserted {inserted_count}"
            )));
        }
        Ok(inserted_count)
    }

    pub async fn meta_cleanup(&self) -> Result<i32> {
        let pool = self.client.lock().await.clone();
        clean_meta_for_test(&pool).await?;
        self.insert_namespace(&Namespace {
            namespace: "default".to_string(),
            properties: "{}".to_string(),
            comment: "".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .await
    }

    pub fn commit_data<'a>(
        &'a self,
        meta_info: MetaInfo,
        commit_op: CommitOp,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        let future: BoxFuture<'a, Result<CommitOutcome>> =
            Box::pin(Self::commit_data_impl(self, meta_info, commit_op));
        future
    }

    async fn commit_data_impl(
        &self,
        meta_info: MetaInfo,
        commit_op: CommitOp,
    ) -> Result<CommitOutcome> {
        self.commit_data_inner(meta_info, commit_op, false).await
    }

    /// `reject_rewrite_conflicts` is set only by the upsert publication: a
    /// full-row replacement computed from a stale snapshot must not be
    /// published over an intervening update/delete. Other MergeCommit callers
    /// (IVM rebuilds, SDK hash-keyed appends) treat merge as an append and
    /// legitimately rebase over those ops.
    async fn commit_data_inner(
        &self,
        meta_info: MetaInfo,
        commit_op: CommitOp,
        reject_rewrite_conflicts: bool,
    ) -> Result<CommitOutcome> {
        let table_info = meta_info.table_info.ok_or(LakeSoulMetaDataError::Internal(
            "table info missing".to_string(),
        ))?;

        // Serialize same-process writers that would otherwise claim the same
        // `(table, partition, version)` slot. Acquire in sorted order so a
        // multi-partition commit cannot deadlock against another one that
        // names the same partitions in a different order. Guards live until
        // the end of this call, covering the fresh read, the plan and every
        // publication attempt. Cross-process writers still use the CAS retry.
        let partition_desc_list = meta_info
            .list_partition
            .iter()
            .map(|partition_info| partition_info.partition_desc.clone())
            .collect::<Vec<_>>();
        let mut lock_keys = partition_desc_list
            .iter()
            .map(|desc| format!("{}|{}", table_info.table_id, desc))
            .collect::<Vec<_>>();
        lock_keys.sort();
        lock_keys.dedup();
        let mut guards = Vec::with_capacity(lock_keys.len());
        for key in lock_keys {
            let mutex = {
                let mut locks =
                    self.commit_locks.lock().unwrap_or_else(|p| p.into_inner());
                Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
            };
            guards.push(mutex.lock_owned().await);
        }

        // Table metadata mutations are part of the commit contract and are
        // applied identically to the JVM coordinator (`DBManager.commitData`).
        if !table_info.table_name.is_empty() {
            self.update_table_short_name(
                &table_info.table_path,
                &table_info.table_id,
                &table_info.table_name,
                &table_info.table_namespace,
            )
            .await?;
        }
        self.update_table_properties(&table_info.table_id, &table_info.properties)
            .await?;

        let domain = self
            .get_table_domain(table_info.table_id.as_str())
            .await?
            .domain;
        let read_partition_map = meta_info
            .read_partition_info
            .iter()
            .map(|partition_info| {
                (
                    partition_info.partition_desc.clone(),
                    partition_info.clone(),
                )
            })
            .collect::<HashMap<String, PartitionInfo>>();

        // Optimistic concurrency: a stale read of the current version is
        // resolved against the commits that landed in between, and the insert
        // is retried with a fresh version. Mirrors `DBManager.commitData`.
        let mut planned = HashMap::<String, PartitionInfo>::new();
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            let cur_map = match self
                .get_cur_partition_map(&table_info.table_id, &partition_desc_list)
                .await
            {
                Ok(cur_map) => cur_map,
                Err(error)
                    if is_retryable_conflict(&error) && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            // Idempotent replay: an append or merge must never publish a
            // snapshot twice, and a late replay of any operation (the head has
            // moved past the version the caller read) is already visible. An
            // update, compaction, or delete that reads the current version
            // explicitly re-asserts a rewrite and is planned normally.
            let replay_eligible =
                matches!(commit_op, CommitOp::AppendCommit | CommitOp::MergeCommit)
                    || meta_info.list_partition.iter().all(|partition_info| {
                        let head_version = cur_map
                            .get(&partition_info.partition_desc)
                            .map(|cur| i64::from(cur.version))
                            .unwrap_or(-1);
                        match read_partition_map.get(&partition_info.partition_desc) {
                            Some(read) => i64::from(read.version) < head_version,
                            // No read info: a late retry that must never mint a new
                            // version.
                            None => true,
                        }
                    });
            if self
                .all_data_commits_already_committed(&meta_info.list_partition)
                .await?
                && replay_eligible
            {
                return Ok(CommitOutcome::AlreadyCommitted);
            }

            let new_partition_list = match self
                .plan_partition_commit(
                    &table_info,
                    &domain,
                    commit_op,
                    &meta_info.list_partition,
                    &read_partition_map,
                    &cur_map,
                    &mut planned,
                    reject_rewrite_conflicts,
                )
                .await
            {
                Ok(new_partition_list) => new_partition_list,
                Err(error)
                    if is_retryable_conflict(&error) && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };

            if new_partition_list.is_empty() {
                return Ok(match commit_op {
                    CommitOp::CompactionCommit => CommitOutcome::Superseded,
                    _ => CommitOutcome::AlreadyCommitted,
                });
            }

            // A skipped partition keeps its head, so the data commits it
            // carried must not be marked published. Ids are scoped per
            // partition: Spark streaming and Flink reuse one commit id across
            // every partition of a batch, so a flat id list both mismatches
            // the (table, partition, commit) key and would stamp rows of
            // partitions this commit skipped.
            let mut part_map = HashMap::<String, &PartitionInfo>::new();
            for partition_info in &meta_info.list_partition {
                part_map.insert(partition_info.partition_desc.clone(), partition_info);
            }
            let mut partitions = Vec::with_capacity(new_partition_list.len());
            for published in &new_partition_list {
                let raw = part_map
                    .get(published.partition_desc.as_str())
                    .copied()
                    .expect("published partition was submitted");
                partitions.push(entity::PartitionCommitEntry {
                    partition_info: Some(published.clone()),
                    commit_id: raw.snapshot.clone(),
                });
            }
            let expected = new_partition_list.len();
            let publication_version = new_partition_list
                .iter()
                .map(|partition_info| partition_info.version)
                .max()
                .unwrap_or(0);
            let inserted = match self.transaction_insert_partition_info(partitions).await
            {
                Ok(inserted) => inserted,
                Err(LakeSoulMetaDataError::CommitConflict(_))
                    if commit_op != CommitOp::DeleteCommit
                        && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt).await;
                    continue;
                }
                Err(error)
                    if is_retryable_conflict(&error) && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if inserted as usize == expected {
                info!(
                    "Commit Done for {:?}, partition_version={:?}",
                    commit_op, publication_version
                );
                return Ok(CommitOutcome::Committed);
            }
            debug!(
                "commit of {:?} conflicted on attempt {} (expected {} partition rows, inserted {})",
                commit_op, attempt, expected, inserted
            );
            if attempt < MAX_COMMIT_ATTEMPTS {
                commit_backoff(attempt).await;
            }
        }

        Err(LakeSoulMetaDataError::CommitConflict(format!(
            "commit of {commit_op:?} failed after {MAX_COMMIT_ATTEMPTS} attempts because of concurrent writers on table {}",
            table_info.table_id
        )))
    }

    /// Plan the partition rows inserted by one commit attempt.
    ///
    /// Mirrors `DBManager.commitData` with its `appendConflict` /
    /// `mergeConflict` / `updateConflict` / `compactionConflict` retries folded
    /// in: when the version the caller read is stale, the commits that landed
    /// in between decide whether this commit can be merged, must be rejected or
    /// must skip the partition. `planned` carries rows computed by a previous
    /// attempt so an append that only conflicted on another partition is not
    /// applied twice.
    #[allow(clippy::too_many_arguments)]
    async fn plan_partition_commit(
        &self,
        table_info: &TableInfo,
        domain: &str,
        commit_op: CommitOp,
        list_partition: &[PartitionInfo],
        read_partition_map: &HashMap<String, PartitionInfo>,
        cur_map: &HashMap<String, PartitionInfo>,
        planned: &mut HashMap<String, PartitionInfo>,
        reject_rewrite_conflicts: bool,
    ) -> Result<Vec<PartitionInfo>> {
        match commit_op {
            CommitOp::AppendCommit | CommitOp::MergeCommit => {
                let mut new_partition_list = Vec::with_capacity(list_partition.len());
                for partition_info in list_partition {
                    let partition_desc = &partition_info.partition_desc;
                    let cur_version = cur_map
                        .get(partition_desc)
                        .map(|info| i64::from(info.version))
                        .unwrap_or(-1);

                    if let Some(previous) = planned.get(partition_desc)
                        && cur_version + 1 == i64::from(previous.version)
                    {
                        new_partition_list.push(previous.clone());
                        continue;
                    }

                    let mut cur_partition_info = match cur_map.get(partition_desc) {
                        Some(info) => info.clone(),
                        None => PartitionInfo {
                            table_id: table_info.table_id.clone(),
                            partition_desc: partition_desc.clone(),
                            version: -1,
                            domain: domain.to_string(),
                            ..Default::default()
                        },
                    };

                    // A merge rebases over commits the caller could not see:
                    // compaction, append or another merge only add/rewrite
                    // files and are folded into the current head. An update or
                    // delete in between replaced the file set this upsert's
                    // rows were computed against, so reusing it would
                    // resurrect stale rows; report a conflict instead.
                    if commit_op == CommitOp::MergeCommit && reject_rewrite_conflicts {
                        let read_version = read_partition_map
                            .get(partition_desc)
                            .map(|info| i64::from(info.version))
                            .unwrap_or(0);
                        if read_version < cur_version {
                            let middle_ops = self
                                .get_commit_ops_between_versions(
                                    &table_info.table_id,
                                    partition_desc,
                                    read_version + 1,
                                    cur_version,
                                )
                                .await?;
                            if middle_ops.contains(&CommitOp::UpdateCommit)
                                || middle_ops.contains(&CommitOp::DeleteCommit)
                            {
                                return Err(LakeSoulMetaDataError::CommitConflict(
                                    format!(
                                        "merge commit conflicts with a concurrent update or \
                                     delete on table {} partition {} (read version \
                                     {read_version}, current version {cur_version}, middle \
                                     commits {middle_ops:?})",
                                        table_info.table_id, partition_desc
                                    ),
                                ));
                            }
                        }
                    }
                    // Append and merge extend the current head snapshot, exactly
                    // like the JDBC coordinator: the writer layer (Spark/Flink)
                    // owns table-type restrictions such as rejecting a second
                    // append on a hash table.
                    cur_partition_info
                        .snapshot
                        .extend_from_slice(&partition_info.snapshot);
                    cur_partition_info.version += 1;
                    cur_partition_info.commit_op = commit_op as i32;
                    cur_partition_info.expression = partition_info.expression.clone();
                    planned.insert(partition_desc.clone(), cur_partition_info.clone());
                    new_partition_list.push(cur_partition_info);
                }
                Ok(new_partition_list)
            }

            CommitOp::CompactionCommit | CommitOp::UpdateCommit => {
                let mut new_partition_list = Vec::new();
                for partition_info in list_partition {
                    let partition_desc = &partition_info.partition_desc;
                    let mut cur_partition_info = match cur_map.get(partition_desc) {
                        Some(info) => info.clone(),
                        None => PartitionInfo {
                            table_id: table_info.table_id.clone(),
                            partition_desc: partition_desc.clone(),
                            version: -1,
                            domain: domain.to_string(),
                            ..Default::default()
                        },
                    };

                    let read_version = read_partition_map
                        .get(partition_desc)
                        .map(|info| i64::from(info.version))
                        .unwrap_or(0);
                    let cur_version = i64::from(cur_partition_info.version);

                    if read_version == cur_version {
                        cur_partition_info.snapshot = partition_info.snapshot.clone();
                    } else {
                        let middle_ops = self
                            .get_commit_ops_between_versions(
                                &table_info.table_id,
                                partition_desc,
                                read_version + 1,
                                cur_version,
                            )
                            .await?;
                        let has_update = middle_ops.contains(&CommitOp::UpdateCommit);
                        let has_compaction =
                            middle_ops.contains(&CommitOp::CompactionCommit);

                        if commit_op == CommitOp::UpdateCommit {
                            if has_update || (middle_ops.len() > 1 && has_compaction) {
                                return Err(LakeSoulMetaDataError::Internal(format!(
                                    "update commit conflicts with concurrent writes on table {} partition {} (read version {read_version}, current version {cur_version}, middle commits {middle_ops:?})",
                                    table_info.table_id, partition_desc
                                )));
                            }
                            if middle_ops.len() == 1 && has_compaction {
                                let middle_versions = self
                                    .get_partition_versions_in_range(
                                        &table_info.table_id,
                                        partition_desc,
                                        read_version + 1,
                                        cur_version,
                                    )
                                    .await?;
                                let compaction_has_concurrent_appends =
                                    middle_versions.iter().any(|version| {
                                        version.commit_op() == CommitOp::CompactionCommit
                                            && version.snapshot.len() > 1
                                    });
                                if compaction_has_concurrent_appends {
                                    return Err(LakeSoulMetaDataError::Internal(
                                        format!(
                                            "update commit conflicts with a compaction on table {} partition {}",
                                            table_info.table_id, partition_desc
                                        ),
                                    ));
                                }
                                cur_partition_info.snapshot =
                                    partition_info.snapshot.clone();
                            } else {
                                merge_submitted_snapshot(
                                    &mut cur_partition_info,
                                    partition_info,
                                    read_partition_map.get(partition_desc),
                                );
                            }
                        } else {
                            // A compaction only folds the files it read; a
                            // concurrent append is preserved in the merged
                            // snapshot. If a compaction or update landed in
                            // between, drop this partition from the commit:
                            // the concurrent writer already owns a valid
                            // snapshot.
                            if has_update || has_compaction {
                                continue;
                            }
                            merge_submitted_snapshot(
                                &mut cur_partition_info,
                                partition_info,
                                read_partition_map.get(partition_desc),
                            );
                        }
                    }

                    cur_partition_info.version += 1;
                    cur_partition_info.commit_op = commit_op as i32;
                    cur_partition_info.expression = partition_info.expression.clone();
                    new_partition_list.push(cur_partition_info);
                }
                Ok(new_partition_list)
            }

            CommitOp::DeleteCommit => {
                let mut new_partition_list = Vec::new();
                for partition_info in list_partition {
                    let partition_desc = &partition_info.partition_desc;

                    if !read_partition_map.contains_key(partition_desc) {
                        continue;
                    }

                    let mut cur_partition_info = match cur_map.get(partition_desc) {
                        Some(info) => info.clone(),
                        None => continue,
                    };

                    cur_partition_info.version += 1;
                    cur_partition_info.commit_op = commit_op as i32;
                    cur_partition_info.expression = partition_info.expression.clone();
                    cur_partition_info.snapshot.clear();

                    new_partition_list.push(cur_partition_info);
                }
                Ok(new_partition_list)
            }
        }
    }

    /// The distinct commit ops of the partition versions in
    /// `[from_version, to_version]`.
    async fn get_commit_ops_between_versions(
        &self,
        table_id: &str,
        partition_desc: &str,
        from_version: i64,
        to_version: i64,
    ) -> Result<Vec<CommitOp>> {
        if to_version < from_version {
            return Ok(Vec::new());
        }
        let wrapper = self
            .execute_query(
                DaoType::ListCommitOpsBetweenVersions as i32,
                [
                    table_id,
                    partition_desc,
                    &clamp_version(from_version).to_string(),
                    &clamp_version(to_version).to_string(),
                ]
                .join(PARAM_DELIM),
            )
            .await?;
        Ok(wrapper
            .partition_info
            .iter()
            .map(|info| info.commit_op())
            .collect())
    }

    async fn get_cur_partition_map(
        &self,
        table_id: &str,
        partition_desc_list: &[String],
    ) -> Result<HashMap<String, PartitionInfo>> {
        Ok(self
            .get_partition_info_by_table_id_and_partition_list(
                table_id,
                partition_desc_list,
            )
            .await?
            .iter()
            .map(|partition_info| {
                (
                    partition_info.partition_desc.clone(),
                    partition_info.clone(),
                )
            })
            .collect())
    }

    /// Whether every data commit carried by `partitions` is already published.
    ///
    /// Publishing again would either mint a duplicate partition version or be a
    /// no-op, so the coordinator reports `AlreadyCommitted` instead.
    async fn all_data_commits_already_committed(
        &self,
        partitions: &[PartitionInfo],
    ) -> Result<bool> {
        let mut saw_commit = false;
        for partition in partitions {
            if partition.snapshot.is_empty() {
                continue;
            }
            saw_commit = true;
            // These are prospective publication IDs: a missing commit means
            // "not already committed", not an invalid published read snapshot.
            let commits = self
                .get_data_commit_info_of_single_partition(partition, false)
                .await?;
            if commits.len() != partition.snapshot.len()
                || commits.iter().any(|commit| !commit.committed)
            {
                return Ok(false);
            }
        }
        Ok(saw_commit)
    }

    pub async fn commit_data_commit_info(
        &self,
        data_commit_info: DataCommitInfo,
    ) -> Result<CommitOutcome> {
        let table_id = &data_commit_info.table_id;
        let partition_desc = &data_commit_info.partition_desc;
        let commit_op = data_commit_info.commit_op;
        let commit_id =
            &data_commit_info
                .commit_id
                .ok_or(LakeSoulMetaDataError::Internal(
                    "commit_id missing".to_string(),
                ))?;
        let commit_id_str =
            uuid::Uuid::from_u64_pair(commit_id.high, commit_id.low).to_string();
        match self
            .get_single_data_commit_info(table_id, partition_desc, &commit_id_str)
            .await?
        {
            Some(data_commit_info) if data_commit_info.committed => {
                return Ok(CommitOutcome::AlreadyCommitted);
            }
            None => {
                self.insert_data_commit_info(&data_commit_info).await?;
            }
            _ => {}
        };
        let table_info = self.get_table_info_by_table_id(table_id).await?;
        let domain = self.get_table_domain(table_id).await?.domain;
        self.commit_data(
            MetaInfo {
                table_info,
                list_partition: vec![PartitionInfo {
                    table_id: table_id.clone(),
                    partition_desc: partition_desc.clone(),
                    commit_op,
                    domain,
                    snapshot: vec![*commit_id],
                    ..Default::default()
                }],
                ..Default::default()
            },
            CommitOp::try_from(commit_op).map_err(|_| {
                LakeSoulMetaDataError::Internal("unknown commit_op".to_string())
            })?,
        )
        .await
    }

    /// Publish several partitions' files in one PostgreSQL transaction.
    ///
    /// This is the atomic form of [`commit_data_commit_info`](Self::commit_data_commit_info):
    /// either every partition's snapshot is extended and every data-commit row
    /// is marked published, or none of them is. Rows whose commit is already
    /// published are left alone, and rows staged by an earlier attempt are
    /// reused instead of inserted twice.
    pub fn commit_data_commit_infos<'a>(
        &'a self,
        data_commit_info_list: Vec<DataCommitInfo>,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        let future: BoxFuture<'a, Result<CommitOutcome>> = Box::pin(
            Self::commit_data_commit_infos_impl(self, data_commit_info_list),
        );
        future
    }

    async fn commit_data_commit_infos_impl(
        &self,
        data_commit_info_list: Vec<DataCommitInfo>,
    ) -> Result<CommitOutcome> {
        let Some(first) = data_commit_info_list.first() else {
            return Ok(CommitOutcome::AlreadyCommitted);
        };
        let table_id = first.table_id.clone();
        if data_commit_info_list
            .iter()
            .any(|info| info.table_id != table_id)
        {
            return Err(LakeSoulMetaDataError::Internal(
                "a data commit batch must belong to one table".to_string(),
            ));
        }

        let mut to_stage = Vec::new();
        let mut to_publish = Vec::new();
        for data_commit_info in data_commit_info_list {
            let commit_id =
                data_commit_info
                    .commit_id
                    .ok_or(LakeSoulMetaDataError::Internal(
                        "commit_id missing".to_string(),
                    ))?;
            let commit_id_str =
                uuid::Uuid::from_u64_pair(commit_id.high, commit_id.low).to_string();
            match self
                .get_single_data_commit_info(
                    &table_id,
                    &data_commit_info.partition_desc,
                    &commit_id_str,
                )
                .await?
            {
                Some(existing) if existing.committed => {}
                Some(_) => to_publish.push(data_commit_info),
                None => {
                    to_stage.push(data_commit_info.clone());
                    to_publish.push(data_commit_info);
                }
            }
        }
        if to_publish.is_empty() {
            return Ok(CommitOutcome::AlreadyCommitted);
        }
        // A consistent order avoids opposite-order partition conflicts when
        // two statements publish the same partition set concurrently.
        to_stage.sort_by(|left, right| left.partition_desc.cmp(&right.partition_desc));
        to_publish.sort_by(|left, right| left.partition_desc.cmp(&right.partition_desc));
        let table_info = self
            .get_table_info_by_table_id(&table_id)
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} not found while publishing data commits"
                ))
            })?;
        // A commit row is owned by its table, so its domain is the table's
        // domain, exactly like the partition rows published with it in this
        // same call. A caller that leaves the proto default (empty string)
        // or hard-codes another value must not disagree with that: under
        // the RBAC row-level security policies an empty domain makes the
        // row invisible to every Postgres role.
        let domain = &table_info.domain;
        // Stage the new rows in one transaction; publication below flips them
        // to committed together with the partition versions.
        if !to_stage.is_empty() {
            for staged in to_stage.iter_mut() {
                staged.domain = domain.clone();
            }
            self.transaction_insert_data_commit_info(to_stage).await?;
        }

        let list_partition = to_publish
            .iter()
            .map(|data_commit_info| {
                let commit_id =
                    data_commit_info.commit_id.expect("commit id checked above");
                PartitionInfo {
                    table_id: table_id.clone(),
                    partition_desc: data_commit_info.partition_desc.clone(),
                    commit_op: data_commit_info.commit_op,
                    domain: domain.clone(),
                    snapshot: vec![commit_id],
                    ..Default::default()
                }
            })
            .collect::<Vec<_>>();
        self.commit_data(
            MetaInfo {
                table_info: Some(table_info),
                list_partition,
                ..Default::default()
            },
            CommitOp::AppendCommit,
        )
        .await
    }

    /// Publish files whose keys were validated against `expected_partitions`.
    ///
    /// Capture those partition versions before planning the existing-key scan.
    /// Missing partitions have expected version -1. Every affected partition
    /// must still have exactly its expected version; this method never rebases
    /// or retries a conflicting commit. All partition rows and their committed
    /// data-commit rows are published in one PostgreSQL transaction.
    ///
    /// The next-version unique key also arbitrates with ordinary writers that
    /// do not use this API. The `table_info` row is share-locked for the whole
    /// transaction, so a destructive DROP (which locks it exclusively and
    /// deletes all rows in one transaction) serializes with this publication:
    /// either the drop committed first and this call fails with `NotFound`
    /// before publishing, or this call published and the drop removes its
    /// rows too. Partition versions are not removed and reused while
    /// validation is in flight beyond that identity lock (no GC/read lease).
    ///
    /// The generic [`Self::commit_data`] path publishes through the
    /// `TransactionInsertPartitionInfo` DAO, which share-locks the same row in
    /// its own transaction (`lock_existing_tables`), so a DROP serializes with
    /// it too. That path rebases over intervening commits, though, so
    /// read-modify-write statements use this method, not that one.
    pub async fn commit_insert_only(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        files: Vec<DataFileInfo>,
    ) -> Result<Vec<String>> {
        self.commit_append_files(table_info, expected_partitions, files, false)
            .await
    }

    /// Publish rows that were read from `expected_partitions` and rewritten.
    ///
    /// Same per-partition version validation and atomic publication as
    /// [`Self::commit_insert_only`]; the insert-only "a key must not already
    /// exist" rule is not part of this method (it lives in the writer). The
    /// table identity, schema and properties the statement was analysed
    /// against are re-checked inside the commit transaction, so a DROP or
    /// rebuild of the same name cannot receive these files.
    pub async fn commit_update(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        files: Vec<DataFileInfo>,
    ) -> Result<Vec<String>> {
        self.commit_append_files(table_info, expected_partitions, files, true)
            .await
    }

    /// Publish a hash-keyed upsert's rewritten files, rebasing on a stale
    /// partition version when the commits in between are compatible.
    ///
    /// This is the commit-only retry of `INSERT ... ON CONFLICT DO UPDATE`.
    /// The rows were computed from `expected_partitions`; nothing is recomputed
    /// or re-uploaded here. Each attempt of [`Self::commit_data`] re-reads the
    /// current partition heads and rebuilds the snapshot from them:
    /// compaction, append and merge commits that landed in between are folded
    /// in (`head.snapshot ++ submitted`), while an intervening update or
    /// delete replaces the file set the rows were computed against and is
    /// reported as a conflict instead of silently resurrecting old rows.
    ///
    /// Commit ids are generated once and staged before the first attempt, so a
    /// publication that raced with another writer is idempotently replayed
    /// rather than minting a second version. Identity is verified against the
    /// primary before staging, like the other read-modify-write commits.
    pub async fn commit_merge_with_retry(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        files: Vec<DataFileInfo>,
    ) -> Result<Vec<String>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        self.verify_table_definition(table_info).await?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| LakeSoulMetaDataError::Internal(error.to_string()))?
            .as_millis() as i64;
        let domain = self.get_table_domain(&table_info.table_id).await?.domain;

        let data_commits = data_commit_info_list_from_files(
            table_info,
            files,
            CommitOp::MergeCommit,
            timestamp,
            &domain,
        );
        let commit_ids = data_commits
            .iter()
            .filter_map(|info| info.commit_id)
            .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
            .collect::<Vec<_>>();
        let list_partition = data_commits
            .iter()
            .map(|data_commit| PartitionInfo {
                table_id: table_info.table_id.clone(),
                partition_desc: data_commit.partition_desc.clone(),
                commit_op: CommitOp::MergeCommit.into(),
                snapshot: data_commit.commit_id.into_iter().collect(),
                domain: domain.clone(),
                ..Default::default()
            })
            .collect::<Vec<_>>();

        self.transaction_insert_data_commit_info(data_commits)
            .await?;
        match self
            .commit_data_inner(
                MetaInfo {
                    table_info: Some(table_info.clone()),
                    list_partition,
                    read_partition_info: expected_partitions.to_vec(),
                },
                CommitOp::MergeCommit,
                true,
            )
            .await?
        {
            CommitOutcome::Committed | CommitOutcome::AlreadyCommitted => Ok(commit_ids),
            CommitOutcome::Superseded => Err(LakeSoulMetaDataError::CommitConflict(
                "the merge was superseded by a concurrent update; retry the statement"
                    .to_string(),
            )),
        }
    }

    /// Replace the current file set of the touched partitions with `files`.
    ///
    /// This is the publication of a DELETE/MERGE rewrite: every touched
    /// partition gets one `UpdateCommit` whose snapshot contains exactly the
    /// new commit, so old files are no longer read. Partitions in
    /// `empty_partitions` are published with an empty snapshot (all their rows
    /// were removed). The table definition is re-checked against the primary
    /// before publication, so a concurrent `ALTER TABLE` is reported as a
    /// retryable conflict.
    pub fn commit_replace<'a>(
        &'a self,
        table_info: &'a TableInfo,
        expected_partitions: &'a [PartitionInfo],
        files: Vec<DataFileInfo>,
        empty_partitions: Vec<PartitionInfo>,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        let future: BoxFuture<'a, Result<Vec<String>>> =
            Box::pin(Self::commit_replace_impl(
                self,
                table_info,
                expected_partitions,
                files,
                empty_partitions,
            ));
        future
    }

    async fn commit_replace_impl(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        files: Vec<DataFileInfo>,
        empty_partitions: Vec<PartitionInfo>,
    ) -> Result<Vec<String>> {
        if files.is_empty() && empty_partitions.is_empty() {
            return Ok(Vec::new());
        }
        self.verify_table_definition(table_info).await?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| LakeSoulMetaDataError::Internal(error.to_string()))?
            .as_millis() as i64;
        let domain = self.get_table_domain(&table_info.table_id).await?.domain;

        let mut by_partition: HashMap<String, Vec<DataFileInfo>> = HashMap::new();
        for file in files {
            by_partition
                .entry(file.partition_desc.clone())
                .or_default()
                .push(file);
        }

        let mut data_commits = Vec::with_capacity(by_partition.len());
        let mut list_partition =
            Vec::with_capacity(by_partition.len() + empty_partitions.len());
        let mut commit_ids = Vec::with_capacity(by_partition.len());
        for (partition_desc, files) in by_partition {
            let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
            let commit_id = entity::Uuid { high, low };
            data_commits.push(DataCommitInfo {
                table_id: table_info.table_id.clone(),
                partition_desc: partition_desc.clone(),
                commit_id: Some(commit_id),
                file_ops: files
                    .into_iter()
                    .map(|file| entity::DataFileOp {
                        path: file.path,
                        file_op: entity::FileOp::Add.into(),
                        size: file.size,
                        file_exist_cols: file.file_exist_cols,
                    })
                    .collect(),
                commit_op: CommitOp::UpdateCommit.into(),
                timestamp,
                committed: false,
                domain: domain.clone(),
                pinned: false,
            });
            list_partition.push(PartitionInfo {
                table_id: table_info.table_id.clone(),
                partition_desc,
                commit_op: CommitOp::UpdateCommit.into(),
                snapshot: vec![commit_id],
                domain: domain.clone(),
                ..Default::default()
            });
            commit_ids.push(uuid::Uuid::from_u64_pair(high, low).to_string());
        }

        let file_descs = list_partition
            .iter()
            .map(|partition| partition.partition_desc.clone())
            .collect::<HashSet<_>>();
        for partition in empty_partitions {
            if file_descs.contains(partition.partition_desc.as_str()) {
                continue;
            }
            list_partition.push(PartitionInfo {
                table_id: table_info.table_id.clone(),
                partition_desc: partition.partition_desc,
                commit_op: CommitOp::UpdateCommit.into(),
                snapshot: Vec::new(),
                domain: domain.clone(),
                ..Default::default()
            });
        }

        self.transaction_insert_data_commit_info(data_commits)
            .await?;
        match self
            .commit_data(
                MetaInfo {
                    table_info: Some(table_info.clone()),
                    list_partition,
                    read_partition_info: expected_partitions.to_vec(),
                },
                CommitOp::UpdateCommit,
            )
            .await?
        {
            CommitOutcome::Committed | CommitOutcome::AlreadyCommitted => Ok(commit_ids),
            CommitOutcome::Superseded => Err(LakeSoulMetaDataError::CommitConflict(
                "the rewrite was superseded by a concurrent update; retry the statement"
                    .to_string(),
            )),
        }
    }

    /// Publish an empty snapshot for every selected partition.
    ///
    /// `DeleteCommit` advances the partition version and clears its snapshot.
    /// Old commits and files stay in place, so a pinned snapshot can still read
    /// the pre-truncate relation; GC reclaims the files later.
    pub fn commit_delete<'a>(
        &'a self,
        table_info: &'a TableInfo,
        expected_partitions: &'a [PartitionInfo],
        partitions: Vec<PartitionInfo>,
    ) -> BoxFuture<'a, Result<()>> {
        let future: BoxFuture<'a, Result<()>> = Box::pin(Self::commit_delete_impl(
            self,
            table_info,
            expected_partitions,
            partitions,
        ));
        future
    }

    async fn commit_delete_impl(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        partitions: Vec<PartitionInfo>,
    ) -> Result<()> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.verify_table_definition(table_info).await?;
        let domain = self.get_table_domain(&table_info.table_id).await?.domain;
        let list_partition = partitions
            .into_iter()
            .map(|partition| PartitionInfo {
                table_id: table_info.table_id.clone(),
                partition_desc: partition.partition_desc,
                commit_op: CommitOp::DeleteCommit.into(),
                domain: domain.clone(),
                ..Default::default()
            })
            .collect();
        self.commit_data(
            MetaInfo {
                table_info: Some(table_info.clone()),
                list_partition,
                read_partition_info: expected_partitions.to_vec(),
            },
            CommitOp::DeleteCommit,
        )
        .await?;
        Ok(())
    }

    /// Publish a `TRUNCATE` across every target in one metadata transaction.
    ///
    /// Every selected partition gets a new version with an empty snapshot and
    /// `DeleteCommit`. Every table row is locked and re-checked first, so a
    /// concurrent DROP or redefinition aborts the whole statement.
    pub fn commit_truncate<'a>(
        &'a self,
        targets: Vec<TruncateTarget>,
    ) -> BoxFuture<'a, Result<()>> {
        let future: BoxFuture<'a, Result<()>> =
            Box::pin(Self::commit_truncate_impl(self, targets));
        future
    }

    async fn commit_truncate_impl(&self, mut targets: Vec<TruncateTarget>) -> Result<()> {
        targets.retain(|target| !target.partitions.is_empty());
        if targets.is_empty() {
            return Ok(());
        }
        targets.sort_by(|left, right| {
            left.table_info.table_id.cmp(&right.table_info.table_id)
        });
        if targets
            .windows(2)
            .any(|pair| pair[0].table_info.table_id == pair[1].table_info.table_id)
        {
            return Err(LakeSoulMetaDataError::Internal(
                "a table appears twice in one truncate".to_string(),
            ));
        }
        if let [target] = targets.as_slice() {
            // A single table is the common case; `commit_data` already has the
            // retry/version machinery for `DeleteCommit`. The multi-table path
            // needs its own transaction for cross-table atomicity.
            return self
                .commit_delete(
                    &target.table_info,
                    &target.partitions,
                    target.partitions.clone(),
                )
                .await;
        }
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            match self.try_commit_truncate(&targets).await {
                Ok(()) => return Ok(()),
                Err(LakeSoulMetaDataError::CommitConflict(_))
                    if attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(LakeSoulMetaDataError::CommitConflict(
            "truncate lost the partition version race; retry the statement".to_string(),
        ))
    }

    /// The current `table_id` for a table name, read directly from the primary.
    ///
    /// The metadata client memoizes table-info queries; a same-process
    /// DROP + CREATE invalidates the row, not that memo. A prepared statement's
    /// identity check must not compare against the memoized old row.
    pub async fn primary_table_id_by_name(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<Option<String>> {
        let primary = self.primary_only().await;
        let pool = primary.pooled_client();
        let pool = pool.lock().await.clone();
        let row = pool
            .query_opt(
                "select table_id from table_info \
                 where table_name = $1::TEXT and table_namespace = $2::TEXT",
                QueryType::RO,
                &[&table_name, &namespace],
            )
            .await?;
        Ok(row.map(|row| row.get(0)))
    }

    /// Re-read the table by id and require the same identity and definition.
    ///
    /// `commit_data` publishes against the `table_info` it is given; without
    /// this check a rewrite planned against an old schema could be committed
    /// after a concurrent `ALTER TABLE` redefined the table.
    async fn verify_table_definition(&self, table_info: &TableInfo) -> Result<()> {
        let primary = self.primary_only().await;
        let pool = primary.pooled_client();
        let pool = pool.lock().await.clone();
        let row = pool
            .query_opt(
                "select domain, table_name, table_namespace, table_schema, \
                 partitions, properties, table_schema_arrow_ipc_json_hash \
                 from table_info where table_id = $1::TEXT",
                QueryType::RO,
                &[&table_info.table_id],
            )
            .await?;
        let Some(row) = row else {
            return Err(LakeSoulMetaDataError::NotFound(format!(
                "table {} no longer exists",
                table_info.table_name
            )));
        };
        let current = TableIdentity::from_row(&row);
        if current != TableIdentity::from_table_info(table_info) {
            return Err(LakeSoulMetaDataError::CommitConflict(format!(
                "table {} was redefined while the statement was running; retry \
                 the statement",
                table_info.table_name
            )));
        }
        Ok(())
    }

    async fn try_commit_truncate(&self, targets: &[TruncateTarget]) -> Result<()> {
        let guard = self.client.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        let select_table = transaction
            .prepare(
                "select domain, table_name, table_namespace, table_schema, \
                 partitions, properties, table_schema_arrow_ipc_json_hash \
                 from table_info where table_id = $1::TEXT for share",
            )
            .await?;
        let select_version = transaction
            .prepare(
                "select version from partition_info \
                 where table_id = $1::TEXT and partition_desc = $2::TEXT \
                 order by version desc limit 1",
            )
            .await?;
        let insert_partition = transaction
            .prepare(
                "insert into partition_info \
                 (table_id, partition_desc, version, commit_op, snapshot, expression, domain) \
                 values ($1::TEXT, $2::TEXT, $3::INT, $4::TEXT, $5::_UUID, $6::TEXT, $7::TEXT)",
            )
            .await?;
        let commit_op = CommitOp::DeleteCommit.as_str_name();
        for target in targets {
            let table_id = &target.table_info.table_id;
            let locked = transaction.query_opt(&select_table, &[table_id]).await?;
            let Some(locked) = locked else {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} no longer exists"
                )));
            };
            let current = TableIdentity::from_row(&locked);
            let expected = TableIdentity::from_table_info(&target.table_info);
            if current != expected {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::CommitConflict(format!(
                    "table {} was redefined while TRUNCATE was running; retry \
                     the statement",
                    target.table_info.table_name
                )));
            }
            let domain: String = locked.get(0);
            let mut cleared = HashSet::new();
            for partition in &target.partitions {
                if !cleared.insert(partition.partition_desc.as_str()) {
                    continue;
                }
                let current_version = transaction
                    .query_opt(&select_version, &[table_id, &partition.partition_desc])
                    .await?
                    .map(|row| row.get::<_, i32>(0))
                    .unwrap_or(-1);
                let next_version = current_version.checked_add(1).ok_or_else(|| {
                    LakeSoulMetaDataError::Internal(format!(
                        "partition version overflow on table {table_id} partition {}",
                        partition.partition_desc
                    ))
                })?;
                let snapshot: Vec<uuid::Uuid> = Vec::new();
                let inserted = transaction
                    .execute(
                        &insert_partition,
                        &[
                            table_id,
                            &partition.partition_desc,
                            &next_version,
                            &commit_op,
                            &snapshot,
                            &"",
                            &domain,
                        ],
                    )
                    .await;
                if let Err(error) = inserted {
                    if error.code().is_some_and(|code| code.code() == "23505") {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::CommitConflict(format!(
                            "lost the partition version race on table {table_id} \
                             partition {}",
                            partition.partition_desc
                        )));
                    }
                    return Err(error.into());
                }
            }
        }
        transaction.commit().await.map_err(|error| {
            if error
                .code()
                .is_some_and(|code| code.code() == "40001" || code.code() == "40P01")
            {
                // A serialization/deadlock failure is retryable as a whole.
                LakeSoulMetaDataError::CommitConflict(error.to_string())
            } else if error.code().is_some_and(|code| {
                matches!(&code.code()[..2], "23" | "40") && code.code() != "40003"
            }) {
                LakeSoulMetaDataError::PostgresError(error)
            } else {
                LakeSoulMetaDataError::InsertCommitOutcomeUnknown(error)
            }
        })?;
        Ok(())
    }

    async fn commit_append_files(
        &self,
        table_info: &TableInfo,
        expected_partitions: &[PartitionInfo],
        files: Vec<DataFileInfo>,
        verify_identity: bool,
    ) -> Result<Vec<String>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| LakeSoulMetaDataError::Internal(error.to_string()))?
            .as_millis() as i64;
        let guard = self.client.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        // Share-lock the table identity row. A destructive DROP takes the
        // same row exclusively (`delete_table_by_table_id_cascade`), so the
        // two orders are safe: either the DROP committed first and this row
        // is gone (the statement fails before publishing anything), or this
        // publication commits first and the DROP then removes its rows too.
        // Without the lock, a DROP could commit between the read and the
        // inserts below and leave orphan partition/data-commit rows.
        let locked = transaction
            .query_opt(
                "select domain, table_name, table_namespace, table_schema, \
                 partitions, properties, table_schema_arrow_ipc_json_hash \
                 from table_info where table_id = $1::TEXT for share",
                &[&table_info.table_id],
            )
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {} no longer exists",
                    table_info.table_id
                ))
            })?;
        let domain: String = locked.get(0);
        if verify_identity {
            let current = TableIdentity::from_row(&locked);
            let expected = TableIdentity::from_table_info(table_info);
            if current != expected {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::CommitConflict(format!(
                    "table {} was redefined while the statement was running; \
                     retry the statement",
                    table_info.table_id
                )));
            }
        }
        let mut data_commits = data_commit_info_list_from_files(
            table_info,
            files,
            CommitOp::AppendCommit,
            timestamp,
            &domain,
        );
        // A consistent order avoids opposite-order partition conflicts between
        // multi-partition insert-only statements.
        data_commits.sort_unstable_by(|left, right| {
            left.partition_desc.cmp(&right.partition_desc)
        });
        let expected_versions = expected_partitions
            .iter()
            .map(|partition| (partition.partition_desc.as_str(), partition.version))
            .collect::<HashMap<_, _>>();
        let select_partition = transaction
            .prepare(
                "select version, snapshot from partition_info \
                 where table_id = $1::TEXT and partition_desc = $2::TEXT \
                 order by version desc limit 1",
            )
            .await?;
        let insert_partition = transaction
            .prepare(
                "insert into partition_info \
                 (table_id, partition_desc, version, commit_op, snapshot, expression, domain) \
                 values ($1::TEXT, $2::TEXT, $3::INT, $4::TEXT, $5::_UUID, $6::TEXT, $7::TEXT)",
            )
            .await?;
        let insert_data_commit = transaction
            .prepare(
                "insert into data_commit_info \
                 (table_id, partition_desc, commit_id, file_ops, commit_op, timestamp, committed, domain) \
                 values ($1::TEXT, $2::TEXT, $3::UUID, $4::_data_file_op, $5::TEXT, $6::BIGINT, TRUE, $7::TEXT)",
            )
            .await?;
        let commit_op = CommitOp::AppendCommit.as_str_name();
        let mut commit_ids = Vec::with_capacity(data_commits.len());
        for data_commit in data_commits {
            let partition_desc = &data_commit.partition_desc;
            let expected_version = expected_versions
                .get(partition_desc.as_str())
                .copied()
                .unwrap_or(-1);
            let current = transaction
                .query_opt(&select_partition, &[&table_info.table_id, partition_desc])
                .await?;
            let current_version = current
                .as_ref()
                .map(|row| row.get::<_, i32>(0))
                .unwrap_or(-1);
            if current_version != expected_version {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::InsertConflict {
                    table_id: table_info.table_id.clone(),
                    partition_desc: partition_desc.clone(),
                    expected_version,
                    actual_version: current_version,
                });
            }
            let next_version = expected_version.checked_add(1).ok_or_else(|| {
                LakeSoulMetaDataError::Internal(format!(
                    "partition version overflow on table {} partition {}",
                    table_info.table_id, partition_desc
                ))
            })?;
            let mut snapshot = current
                .map(|row| row.get::<_, Vec<uuid::Uuid>>(1))
                .unwrap_or_default();
            let commit_id = data_commit.commit_id.ok_or_else(|| {
                LakeSoulMetaDataError::Internal("commit_id missing".to_string())
            })?;
            let commit_id = uuid::Uuid::from_u64_pair(commit_id.high, commit_id.low);
            snapshot.push(commit_id);
            // Do not use ON CONFLICT or retry: another writer may have inserted
            // expected_version + 1 after the read above. Its unique-key conflict
            // must abort every partition and data commit in this transaction.
            if let Err(error) = transaction
                .execute(
                    &insert_partition,
                    &[
                        &table_info.table_id,
                        partition_desc,
                        &next_version,
                        &commit_op,
                        &snapshot,
                        &"",
                        &domain,
                    ],
                )
                .await
            {
                // Both writers can pass the version read above and then race
                // on the `(table_id, partition_desc, version)` primary key.
                // Report that lost race as the retryable metadata conflict
                // instead of leaking the raw unique violation to the caller.
                if error.code().is_some_and(|code| code.code() == "23505") {
                    transaction.rollback().await?;
                    return Err(LakeSoulMetaDataError::CommitConflict(format!(
                        "lost the partition version race on table {} partition \
                         {partition_desc} version {expected_version}",
                        table_info.table_id
                    )));
                }
                return Err(error.into());
            }
            let file_ops = data_commit
                .file_ops
                .iter()
                .map(DataFileOp::from_proto_data_file_op)
                .collect::<Result<Vec<_>>>()?;
            transaction
                .execute(
                    &insert_data_commit,
                    &[
                        &table_info.table_id,
                        partition_desc,
                        &commit_id,
                        &file_ops,
                        &commit_op,
                        &timestamp,
                        &domain,
                    ],
                )
                .await?;
            commit_ids.push(commit_id.to_string());
        }
        transaction.commit().await.map_err(|error| {
            // Constraint/transaction-rollback errors prove the commit aborted.
            // Other server errors can arrive after local durability (for example
            // termination while awaiting synchronous replication).
            if error.code().is_some_and(|code| {
                matches!(&code.code()[..2], "23" | "40") && code.code() != "40003"
            }) {
                LakeSoulMetaDataError::PostgresError(error)
            } else {
                LakeSoulMetaDataError::InsertCommitOutcomeUnknown(error)
            }
        })?;
        Ok(commit_ids)
    }

    /// Allocate a connection-local transaction handle without checking out a
    /// connection. Its first table lock starts a READ COMMITTED transaction.
    pub async fn table_transaction(&self) -> crate::MetadataTransaction {
        crate::MetadataTransaction::new(self.client.lock().await.clone())
    }

    /// Publish the staged writes of a transaction block.
    ///
    /// Data-only wrapper around [`Self::commit_metadata_transaction`].
    pub async fn commit_transaction(
        &self,
        commits: Vec<TransactionTableCommit>,
    ) -> Result<Vec<String>> {
        self.commit_metadata_transaction(MetadataChangeSet {
            data: commits,
            ..Default::default()
        })
        .await
    }

    /// Load the PostgreSQL views stored for one namespace.
    ///
    /// Views are metadata-only objects owned by the PostgreSQL front end; they
    /// are deliberately separate from `table_info` so Spark/Flink catalogs do
    /// not list them as empty tables.
    pub async fn list_pg_views(&self, namespace: &str) -> Result<Vec<PgViewInfo>> {
        let pool = self.client.lock().await.clone();
        let rows = pool
            .query(
                "select view_id, view_namespace, view_schema, view_name, \
                 definition, table_schema, \
                 coalesce(table_schema_arrow_ipc, ''::bytea), \
                 coalesce(table_schema_arrow_ipc_json_hash, ''), \
                 domain, creator \
                 from pg.views where view_namespace = $1::TEXT \
                 order by created_at, view_name",
                QueryType::RO,
                &[&namespace],
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| PgViewInfo {
                view_id: row.get(0),
                view_namespace: row.get(1),
                view_schema: row.get(2),
                view_name: row.get(3),
                definition: row.get(4),
                table_schema: row.get(5),
                table_schema_arrow_ipc: row.get(6),
                table_schema_arrow_ipc_json_hash: row.get(7),
                domain: row.get(8),
                creator: row.get(9),
            })
            .collect())
    }

    /// Publish staged table DDL and data commits in one PostgreSQL transaction.
    pub async fn commit_metadata_transaction(
        &self,
        changes: MetadataChangeSet,
    ) -> Result<Vec<String>> {
        if changes.is_empty() {
            return Ok(Vec::new());
        }
        let pool = self.client.lock().await.clone();
        let mut connection = pool.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        let ids = Self::apply_metadata_changes(&transaction, changes).await?;
        transaction.commit().await.map_err(commit_error)?;
        Ok(ids)
    }

    /// Apply a changeset without ending the caller's PostgreSQL transaction.
    pub(crate) async fn apply_metadata_changes(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        changes: MetadataChangeSet,
    ) -> Result<Vec<String>> {
        let MetadataChangeSet {
            creates,
            alters,
            drops,
            mut data,
            views,
            schemas,
            namespace_comments,
        } = changes;
        validate_and_sort_data_commits(&mut data)?;
        validate_metadata_changes(&creates, &alters, &drops, &data)?;

        // Acquire metadata table locks upfront in one canonical order:
        // `pg.views`, `pg.schemas`, `table_info`.
        //
        // - `pg.views` precedes `pg.schemas` to match the ON DELETE CASCADE
        //   trigger order of `delete from namespace` (see
        //   `script/meta_init.sql` and `V4000001__release_4_1_0.sql`).
        // - Ordinary mixed changesets (for example `BEGIN; CREATE SCHEMA ...;
        //   CREATE VIEW ...; COMMIT;` or data + view changesets) must follow
        //   the same order with `ROW EXCLUSIVE` / `ROW SHARE` locks, or they
        //   can hold `pg.schemas` or `table_info` and wait on `pg.views` while
        //   a concurrent schema `Rename`/`Drop` holds `pg.views` and waits on
        //   them.
        // - Taking the table lock before any `table_info` row locks below also
        //   prevents concurrent schema DDL transactions from deadlocking when
        //   upgrading `RowShareLock` to `ShareRowExclusiveLock`.
        let has_schema_structural_ddl = schemas.iter().any(|change| {
            matches!(
                change,
                PgSchemaChange::Rename { .. } | PgSchemaChange::Drop { .. }
            )
        });
        if has_schema_structural_ddl {
            transaction
                .batch_execute(
                    "lock table pg.views, pg.schemas, table_info \
                     in share row exclusive mode",
                )
                .await?;
        } else {
            let writes_table_info =
                !creates.is_empty() || !alters.is_empty() || !drops.is_empty();
            let mut row_exclusive_tables = Vec::with_capacity(3);
            if !views.is_empty() {
                row_exclusive_tables.push("pg.views");
            }
            if !schemas.is_empty() {
                row_exclusive_tables.push("pg.schemas");
            }
            if writes_table_info {
                row_exclusive_tables.push("table_info");
            }
            let reads_table_info_only = !data.is_empty() && !writes_table_info;
            if row_exclusive_tables.len() >= 2
                || (reads_table_info_only && !row_exclusive_tables.is_empty())
            {
                let mut sql = format!(
                    "lock table {} in row exclusive mode;",
                    row_exclusive_tables.join(", ")
                );
                if reads_table_info_only {
                    sql.push_str(" lock table table_info in row share mode;");
                }
                transaction.batch_execute(&sql).await?;
            }
        }

        // A new table has no row to lock until its CREATE is applied.
        let create_ids = creates
            .iter()
            .map(|table| table.table_id.as_str())
            .collect::<HashSet<_>>();
        let mut locks: BTreeMap<&str, bool> = BTreeMap::new();
        for table in &drops {
            locks.insert(table.table_id.as_str(), true);
        }
        for alter in &alters {
            locks.insert(alter.expected.table_id.as_str(), true);
        }
        for commit in &data {
            if !create_ids.contains(commit.table_info.table_id.as_str()) {
                locks
                    .entry(commit.table_info.table_id.as_str())
                    .or_insert(false);
            }
        }
        for (table_id, exclusive) in locks {
            let sql = if exclusive {
                "select 1 from table_info where table_id = $1::TEXT for update"
            } else {
                "select 1 from table_info where table_id = $1::TEXT for share"
            };
            if transaction.query_opt(sql, &[&table_id]).await?.is_none() {
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} no longer exists"
                )));
            }
        }

        // Drop contained objects before their schema. Table drops come before
        // schema drops so `DROP SCHEMA ... CASCADE` can publish the whole set
        // in one transaction, and view drops do the same for views.
        for table in &drops {
            delete_table_by_table_id_cascade_in_transaction(transaction, table).await?;
        }
        Self::apply_pg_view_drops(transaction, &views).await?;
        Self::apply_pg_schema_drops(transaction, &schemas, &alters, &views).await?;

        // A rename is visible to every table and view change below, so it runs
        // after drops freed a target name and before creates use the new name.
        Self::apply_pg_schema_renames(transaction, &schemas).await?;
        Self::apply_pg_schema_creates(transaction, &schemas).await?;

        for table in &creates {
            insert_table_atomic_in_transaction(transaction, table).await?;
        }
        for alter in &alters {
            apply_table_definition(transaction, &alter.expected, &alter.update).await?;
        }
        let commit_ids =
            commit_data_commits_in_transaction(transaction, &data, false).await?;
        Self::apply_pg_view_changes(transaction, &views).await?;
        Self::apply_pg_schema_metadata(transaction, &schemas).await?;
        Self::apply_namespace_comments(transaction, &namespace_comments).await?;
        Ok(commit_ids)
    }

    /// Register schemas inside the metadata transaction.
    async fn apply_pg_schema_creates(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        schemas: &[PgSchemaChange],
    ) -> Result<()> {
        for change in schemas {
            let PgSchemaChange::Create {
                namespace,
                schema,
                creator,
                domain,
                comment,
                if_not_exists,
            } = change
            else {
                continue;
            };
            let inserted = transaction
                .execute(
                    "insert into pg.schemas \
                       (schema_namespace, schema_name, creator, domain, comment) \
                     values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT) \
                     on conflict do nothing",
                    &[namespace, schema, creator, domain, comment],
                )
                .await?;
            if inserted == 0 && !*if_not_exists {
                return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                    "schema \"{schema}\" already exists"
                )));
            }
        }
        Ok(())
    }

    /// Rename schemas and move every table and view with them.
    async fn apply_pg_schema_renames(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        schemas: &[PgSchemaChange],
    ) -> Result<()> {
        let renames: Vec<(&str, &str, &str)> = schemas
            .iter()
            .filter_map(|change| {
                let PgSchemaChange::Rename {
                    namespace,
                    schema,
                    new_schema,
                } = change
                else {
                    return None;
                };
                Some((namespace.as_str(), schema.as_str(), new_schema.as_str()))
            })
            .collect();
        if renames.is_empty() {
            return Ok(());
        }
        // A rename chain such as `a -> b; b -> c` has targets that are also
        // sources. Move every source to a temporary name first, then assign
        // the final names, so map iteration order cannot collide.
        let sources: std::collections::HashSet<&str> =
            renames.iter().map(|(_, schema, _)| *schema).collect();
        for (namespace, _, new_schema) in &renames {
            let target = transaction
                .query_opt(
                    "select 1 from pg.schemas \
                     where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                    &[namespace, new_schema],
                )
                .await?;
            if target.is_some() && !sources.contains(new_schema) {
                return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                    "schema \"{new_schema}\" already exists"
                )));
            }
        }
        let mut moves = Vec::with_capacity(renames.len());
        for (namespace, schema, new_schema) in renames {
            let temporary = format!("__lakesoul_rename_{}", uuid::Uuid::new_v4());
            let renamed = transaction
                .execute(
                    "update pg.schemas set schema_name = $3::TEXT \
                     where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                    &[&namespace, &schema, &temporary],
                )
                .await?;
            if renamed == 0 {
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "schema \"{schema}\" does not exist"
                )));
            }
            transaction
                .execute(
                    "update table_info set pg_schema = $3::TEXT \
                     where table_namespace = $1::TEXT and pg_schema = $2::TEXT",
                    &[&namespace, &schema, &temporary],
                )
                .await?;
            transaction
                .execute(
                    "update pg.views set view_schema = $3::TEXT \
                     where view_namespace = $1::TEXT and view_schema = $2::TEXT",
                    &[&namespace, &schema, &temporary],
                )
                .await?;
            moves.push((namespace, temporary, new_schema));
        }
        for (namespace, temporary, new_schema) in moves {
            transaction
                .execute(
                    "update pg.schemas set schema_name = $3::TEXT \
                     where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                    &[&namespace, &temporary, &new_schema],
                )
                .await?;
            transaction
                .execute(
                    "update table_info set pg_schema = $3::TEXT \
                     where table_namespace = $1::TEXT and pg_schema = $2::TEXT",
                    &[&namespace, &temporary, &new_schema],
                )
                .await?;
            transaction
                .execute(
                    "update pg.views set view_schema = $3::TEXT \
                     where view_namespace = $1::TEXT and view_schema = $2::TEXT",
                    &[&namespace, &temporary, &new_schema],
                )
                .await?;
        }
        Ok(())
    }

    /// Apply schema owner and comment updates after create/rename.
    async fn apply_pg_schema_metadata(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        schemas: &[PgSchemaChange],
    ) -> Result<()> {
        for change in schemas {
            match change {
                PgSchemaChange::SetOwner {
                    namespace,
                    schema,
                    creator,
                } => {
                    let updated = transaction
                        .execute(
                            "update pg.schemas set creator = $3::TEXT \
                             where schema_namespace = $1::TEXT \
                               and schema_name = $2::TEXT",
                            &[namespace, schema, creator],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "schema \"{schema}\" does not exist"
                        )));
                    }
                }
                PgSchemaChange::SetComment {
                    namespace,
                    schema,
                    comment,
                } => {
                    let updated = transaction
                        .execute(
                            "update pg.schemas set comment = $3::TEXT \
                             where schema_namespace = $1::TEXT \
                               and schema_name = $2::TEXT",
                            &[namespace, schema, comment],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "schema \"{schema}\" does not exist"
                        )));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Stage the implicit `public` schema comment on its namespace row.
    async fn apply_namespace_comments(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        comments: &[NamespaceCommentChange],
    ) -> Result<()> {
        for change in comments {
            let updated = transaction
                .execute(
                    "update namespace set comment = coalesce($2::TEXT, '') \
                     where namespace = $1::TEXT",
                    &[&change.namespace, &change.comment],
                )
                .await?;
            if updated == 0 {
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "database \"{}\" does not exist",
                    change.namespace
                )));
            }
        }
        Ok(())
    }

    /// Remove schema registrations after checking that no table or view still
    /// lives in them. The check runs inside the metadata transaction, under
    /// the same snapshot that removes the rows.
    async fn apply_pg_schema_drops(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        schemas: &[PgSchemaChange],
        alters: &[TableAlteration],
        views: &[PgViewChange],
    ) -> Result<()> {
        // Tables and views moved out of the schema earlier in the same
        // block apply after the schema drop; they must not count as
        // remaining objects, or `ALTER ... SET SCHEMA; DROP SCHEMA` would
        // fail with a spurious dependency error. The last move for an
        // object decides where it ends up.
        let final_table_schema = |table_id: &str| -> Option<&str> {
            alters
                .iter()
                .filter(|alter| alter.expected.table_id == table_id)
                .filter_map(|alter| alter.update.pg_schema.as_deref())
                .next_back()
        };
        let final_view_schema = |view_id: &str| -> Option<&str> {
            views
                .iter()
                .filter_map(|change| match change {
                    PgViewChange::SetSchema {
                        view_id: target,
                        new_schema,
                    } if target == view_id => Some(new_schema.as_str()),
                    PgViewChange::Create(info) | PgViewChange::Replace(info)
                        if info.view_id == view_id =>
                    {
                        Some(info.view_schema.as_str())
                    }
                    _ => None,
                })
                .next_back()
        };
        for change in schemas {
            let PgSchemaChange::Drop {
                namespace,
                schema,
                if_exists,
            } = change
            else {
                continue;
            };
            let table_rows = transaction
                .query(
                    "select table_id from table_info \
                     where table_namespace = $1::TEXT and pg_schema = $2::TEXT \
                       and table_name <> ''",
                    &[namespace, schema],
                )
                .await?;
            let has_table = table_rows.iter().any(|row| {
                let table_id: String = row.get(0);
                final_table_schema(&table_id).is_none_or(|target| target == schema)
            });
            let view_rows = transaction
                .query(
                    "select view_id from pg.views \
                     where view_namespace = $1::TEXT and view_schema = $2::TEXT",
                    &[namespace, schema],
                )
                .await?;
            let has_view = view_rows.iter().any(|row| {
                let view_id: String = row.get(0);
                final_view_schema(&view_id).is_none_or(|target| target == schema)
            });
            if has_table || has_view {
                return Err(LakeSoulMetaDataError::DependentObjects(format!(
                    "cannot drop schema \"{schema}\" because other objects depend on it"
                )));
            }
            let deleted = transaction
                .execute(
                    "delete from pg.schemas \
                     where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                    &[namespace, schema],
                )
                .await?;
            if deleted == 0 && !*if_exists {
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "schema \"{schema}\" does not exist"
                )));
            }
        }
        Ok(())
    }

    /// Drop views before their schema is dropped (used by `DROP SCHEMA
    /// ... CASCADE`).
    async fn apply_pg_view_drops(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        views: &[PgViewChange],
    ) -> Result<()> {
        for change in views {
            if let PgViewChange::Drop { view_id } = change {
                let deleted = transaction
                    .execute("delete from pg.views where view_id = $1::TEXT", &[view_id])
                    .await?;
                if deleted == 0 {
                    return Err(LakeSoulMetaDataError::NotFound(format!(
                        "view {view_id} no longer exists"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Apply view DDL inside the metadata transaction.
    async fn apply_pg_view_changes(
        transaction: &(impl tokio_postgres::GenericClient + Sync),
        views: &[PgViewChange],
    ) -> Result<()> {
        for change in views {
            match change {
                PgViewChange::Create(view) | PgViewChange::Replace(view) => {
                    let ipc = view.table_schema_arrow_ipc.as_slice();
                    let updated = transaction
                        .execute(
                            "insert into pg.views (
                           view_id, view_namespace, view_schema, view_name,
                           definition, table_schema, table_schema_arrow_ipc,
                           table_schema_arrow_ipc_json_hash, domain, creator
                         ) values (
                           $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT,
                           $5::TEXT, $6::TEXT, $7::BYTEA,
                           $8::TEXT, $9::TEXT, $10::TEXT
                         )
                         on conflict (view_id) do update set
                           definition = excluded.definition,
                           table_schema = excluded.table_schema,
                           table_schema_arrow_ipc = excluded.table_schema_arrow_ipc,
                           table_schema_arrow_ipc_json_hash =
                             excluded.table_schema_arrow_ipc_json_hash,
                           domain = excluded.domain,
                           updated_at = now()",
                            &[
                                &view.view_id,
                                &view.view_namespace,
                                &view.view_schema,
                                &view.view_name,
                                &view.definition,
                                &view.table_schema,
                                &ipc,
                                &view.table_schema_arrow_ipc_json_hash,
                                &view.domain,
                                &view.creator,
                            ],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "view {} could not be written",
                            view.view_name
                        )));
                    }
                }
                PgViewChange::Rename { view_id, new_name } => {
                    let updated = transaction
                    .execute(
                        "update pg.views set view_name = $2::TEXT, updated_at = now() \
                         where view_id = $1::TEXT",
                        &[view_id, new_name],
                    )
                    .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "view {view_id} no longer exists"
                        )));
                    }
                }
                PgViewChange::SetOwner { view_id, creator } => {
                    let updated = transaction
                        .execute(
                            "update pg.views set creator = $2::TEXT, \
                             updated_at = now() where view_id = $1::TEXT",
                            &[view_id, creator],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "view {view_id} no longer exists"
                        )));
                    }
                }
                PgViewChange::SetSchema {
                    view_id,
                    new_schema,
                } => {
                    let updated = transaction
                        .execute(
                            "update pg.views set view_schema = $2::TEXT, \
                             updated_at = now() where view_id = $1::TEXT",
                            &[view_id, new_schema],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "view {view_id} no longer exists"
                        )));
                    }
                }
                // Drops run before schema drops, in `apply_pg_view_drops`.
                PgViewChange::Drop { .. } => {}
            }
        }
        Ok(())
    }

    /// Publish an unconditional append atomically, validating the table
    /// definition under its identity lock. Retry only definite aborts caused
    /// by partition version races, serialization conflicts, or deadlocks.
    /// An unknown COMMIT result is reported without retrying so the caller
    /// can retain files that may already be visible.
    pub async fn commit_append(
        &self,
        table_info: &TableInfo,
        data_commits: Vec<DataCommitInfo>,
    ) -> Result<Vec<String>> {
        if data_commits.is_empty() {
            return Ok(Vec::new());
        }
        let mut commits = [TransactionTableCommit {
            table_info: table_info.clone(),
            data_commits,
            expected: None,
        }];
        validate_and_sort_data_commits(&mut commits)?;
        let pool = self.client.lock().await.clone();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut connection = pool.get(QueryType::RW).await?;
            let transaction = connection.transaction().await?;
            let commit_ids = match commit_data_commits_in_transaction(
                &transaction,
                &commits,
                true,
            )
            .await
            {
                Ok(commit_ids) => commit_ids,
                Err(error) => {
                    if let Err(rollback) = transaction.rollback().await {
                        connection.discard_on_return();
                        warn!(%rollback, "discarding connection after append rollback failed");
                    }
                    let retryable =
                        matches!(error, LakeSoulMetaDataError::InsertConflict { .. })
                            || is_retryable_conflict(&error);
                    if !retryable || attempt == MAX_COMMIT_ATTEMPTS {
                        return Err(error);
                    }
                    drop(connection);
                    commit_backoff(attempt).await;
                    continue;
                }
            };
            match transaction.commit().await.map_err(commit_error) {
                Ok(()) => return Ok(commit_ids),
                Err(error)
                    if is_retryable_conflict(&error) && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    drop(connection);
                    commit_backoff(attempt).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Commit data files for one table and publish all affected partitions together.
    /// Commit the given files and return the LakeSoul commit ids that were
    /// created (one per partition).
    pub async fn commit_data_files(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
    ) -> Result<Vec<String>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }

        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {table_name} is not found in namespace {namespace}"
                ))
            })?;
        let (_, primary_keys) = parse_table_info_partitions(&table_info.partitions);
        let commit_op = if primary_keys.is_empty() {
            CommitOp::AppendCommit
        } else {
            CommitOp::MergeCommit
        };
        self.commit_data_files_with_commit_op(table_name, namespace, files, commit_op)
            .await
    }

    /// Commit data files for one table using an explicit commit operation.
    /// Commit the given files with an explicit commit op and return the
    /// LakeSoul commit ids that were created (one per partition).
    pub async fn commit_data_files_with_commit_op(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
        commit_op: CommitOp,
    ) -> Result<Vec<String>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }

        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {table_name} is not found in namespace {namespace}"
                ))
            })?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| LakeSoulMetaDataError::Internal(error.to_string()))?
            .as_millis() as i64;
        let domain = self.get_table_domain(&table_info.table_id).await?.domain;

        let data_commit_info_list = data_commit_info_list_from_files(
            &table_info,
            files,
            commit_op,
            timestamp,
            &domain,
        );
        let commit_ids = data_commit_info_list
            .iter()
            .filter_map(|info| info.commit_id)
            .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
            .collect::<Vec<_>>();

        self.transaction_insert_data_commit_info(data_commit_info_list.clone())
            .await?;
        self.commit_data(
            MetaInfo {
                table_info: Some(table_info.clone()),
                list_partition: data_commit_info_list
                    .iter()
                    .map(|data_commit_info| PartitionInfo {
                        table_id: table_info.table_id.clone(),
                        partition_desc: data_commit_info.partition_desc.clone(),
                        commit_op: commit_op.into(),
                        domain: domain.clone(),
                        snapshot: data_commit_info.commit_id.into_iter().collect(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            commit_op,
        )
        .await?;
        Ok(commit_ids)
    }

    /// Commit compacted output files as a compaction of the given input
    /// partitions.
    ///
    /// Unlike [`Self::commit_data_files_with_commit_op`] this passes the read
    /// partition snapshot, so the metadata coordinator can mark the compacted
    /// files as superseded and detect a concurrent append.
    pub async fn commit_compaction(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
        read_partitions: Vec<PartitionInfo>,
    ) -> Result<Vec<String>> {
        self.commit_compaction_parts(
            table_name,
            namespace,
            files,
            read_partitions,
            Vec::new(),
        )
        .await
    }

    /// Whether a compaction read taken from a possibly lagging mirror is still
    /// usable. The read stays usable while its version and snapshot are intact
    /// in the source and only append commits followed it: appends are carried
    /// forward by [`Self::publish_compacted_snapshot`]. An intervening
    /// `UpdateCommit` or `CompactionCommit` replaces the files the read was
    /// built from and invalidates it.
    pub async fn compaction_read_is_current(&self, read: &PartitionInfo) -> Result<bool> {
        let expected: Vec<uuid::Uuid> = read
            .snapshot
            .iter()
            .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low))
            .collect();
        let pool = self.client.lock().await.clone();
        let connection = pool.get(QueryType::RO).await?;
        let Some(row) = connection
            .query_opt(
                "select h.version,
                        (select count(*) from partition_info
                          where table_id=$1 and partition_desc=$2 and version=$3
                            and snapshot=$4::uuid[]),
                        (select count(*) from partition_info
                          where table_id=$1 and partition_desc=$2 and version>$3
                            and commit_op in ('UpdateCommit','CompactionCommit'))
                   from (select version from partition_info
                          where table_id=$1 and partition_desc=$2
                          order by version desc limit 1) h",
                &[
                    &read.table_id,
                    &read.partition_desc,
                    &read.version,
                    &expected,
                ],
            )
            .await?
        else {
            return Ok(false);
        };
        let head: i32 = row.get(0);
        let matching: i64 = row.get(1);
        let replacements: i64 = row.get(2);
        Ok(head >= read.version && matching == 1 && replacements == 0)
    }

    /// Publish a compaction of the mirrored read snapshot, preserving concurrent
    /// commit IDs in head order. As in Spark, an intervening Update/Compaction
    /// supersedes this result; Delete alone does not (even for an empty head).
    pub async fn publish_compacted_snapshot(
        &self,
        table: &TableInfo,
        read: &PartitionInfo,
        commit_id: uuid::Uuid,
        files: &[DataFileInfo],
        discarded: &[&DataFileInfo],
    ) -> Result<bool> {
        let invalid =
            || LakeSoulMetaDataError::Internal("invalid compaction file manifest".into());
        // Replay preserves each surviving add. Use path membership only to
        // keep a still-referenced object out of the discard list.
        let retained: HashSet<_> = files.iter().map(|file| file.path.as_str()).collect();
        if table.table_id != read.table_id
            || files.iter().any(|f| {
                f.partition_desc != read.partition_desc
                    || f.file_op != "add"
                    || f.path.is_empty()
            })
            || discarded.iter().any(|f| {
                f.partition_desc != read.partition_desc
                    || retained.contains(f.path.as_str())
            })
        {
            return Err(invalid());
        }
        let mut identity = table.clone();
        identity.properties =
            serde_json::from_str::<serde_json::Value>(&table.properties)?.to_string();
        let ops: Vec<_> = files
            .iter()
            .map(|f| DataFileOp {
                path: f.path.clone(),
                file_op: f.file_op.clone(),
                size: f.size,
                file_exist_cols: f.file_exist_cols.clone(),
            })
            .collect();
        let paths: Vec<_> = discarded.iter().map(|f| f.path.as_str()).collect();
        let pool = self.client.lock().await.clone();
        let mut connection = pool.get(QueryType::RW).await?;
        for _ in 0..self.max_retry.max(1) {
            let tx = connection.transaction().await?;
            lock_table_identity(&tx, &identity).await?;
            let Some((version, snapshot)) =
                plan_compaction_snapshot(&tx, read, commit_id).await?
            else {
                return Ok(false);
            };
            let inserted = insert_compaction_publication(
                &tx, table, read, version, commit_id, &ops, &snapshot,
            )
            .await?;
            if inserted == 0 {
                tx.rollback().await?;
                continue;
            }
            insert_compaction_discards(
                &tx,
                &table.table_path,
                &read.partition_desc,
                &paths,
            )
            .await?;
            tx.commit().await.map_err(commit_error)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Read the primary after losing a COMMIT acknowledgement.
    pub async fn compaction_is_published(
        &self,
        read: &PartitionInfo,
        id: uuid::Uuid,
    ) -> Result<bool> {
        let pool = self.client.lock().await.clone();
        let connection = pool.get(QueryType::RW).await?;
        Ok(connection.query_opt("select 1 from data_commit_info where table_id=$1 and partition_desc=$2 and commit_id=$3 and committed and commit_op='CompactionCommit'",
            &[&read.table_id,&read.partition_desc,&id]).await?.is_some())
    }

    /// Atomically replace partitions with new files using `UpdateCommit`.
    ///
    /// Unlike a compaction commit, the new snapshot is a logical update: the
    /// incremental changelog exposes its files to downstream views.  This is
    /// what an IVM rebuild writes, so a derived step's consumers reprocess it.
    pub async fn commit_update_parts(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
        read_partitions: Vec<PartitionInfo>,
        empty_partitions: Vec<PartitionInfo>,
    ) -> Result<Vec<String>> {
        self.commit_replace_parts(
            table_name,
            namespace,
            files,
            read_partitions,
            empty_partitions,
            CommitOp::UpdateCommit,
        )
        .await
    }

    /// Atomically replace partitions with new files using `CompactionCommit`.
    /// Partitions in `empty_partitions` are published with an empty snapshot.
    pub async fn commit_compaction_parts(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
        read_partitions: Vec<PartitionInfo>,
        empty_partitions: Vec<PartitionInfo>,
    ) -> Result<Vec<String>> {
        self.commit_replace_parts(
            table_name,
            namespace,
            files,
            read_partitions,
            empty_partitions,
            CommitOp::CompactionCommit,
        )
        .await
    }

    async fn commit_replace_parts(
        &self,
        table_name: &str,
        namespace: &str,
        files: Vec<DataFileInfo>,
        read_partitions: Vec<PartitionInfo>,
        empty_partitions: Vec<PartitionInfo>,
        commit_op: CommitOp,
    ) -> Result<Vec<String>> {
        if files.is_empty() && empty_partitions.is_empty() {
            return Ok(Vec::new());
        }
        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {table_name} is not found in namespace {namespace}"
                ))
            })?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| LakeSoulMetaDataError::Internal(error.to_string()))?
            .as_millis() as i64;
        let domain = self.get_table_domain(&table_info.table_id).await?.domain;
        let data_commit_info_list = data_commit_info_list_from_files(
            &table_info,
            files,
            commit_op,
            timestamp,
            &domain,
        );
        let commit_ids = data_commit_info_list
            .iter()
            .filter_map(|info| info.commit_id)
            .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
            .collect::<Vec<_>>();
        self.transaction_insert_data_commit_info(data_commit_info_list.clone())
            .await?;
        let file_partitions = data_commit_info_list
            .iter()
            .map(|data_commit_info| PartitionInfo {
                table_id: table_info.table_id.clone(),
                partition_desc: data_commit_info.partition_desc.clone(),
                commit_op: commit_op.into(),
                domain: domain.clone(),
                snapshot: data_commit_info.commit_id.into_iter().collect(),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let file_descs = file_partitions
            .iter()
            .map(|partition| partition.partition_desc.clone())
            .collect::<HashSet<_>>();
        let mut list_partition = file_partitions;
        list_partition.extend(
            empty_partitions
                .into_iter()
                .filter(|partition| !file_descs.contains(&partition.partition_desc))
                .map(|partition| PartitionInfo {
                    table_id: table_info.table_id.clone(),
                    partition_desc: partition.partition_desc,
                    commit_op: commit_op.into(),
                    domain: domain.clone(),
                    snapshot: Vec::new(),
                    ..Default::default()
                }),
        );
        self.commit_data(
            MetaInfo {
                table_info: Some(table_info.clone()),
                list_partition,
                read_partition_info: read_partitions,
            },
            commit_op,
        )
        .await?;
        Ok(commit_ids)
    }

    pub async fn get_table_domain(&self, table_id: &str) -> Result<TableNameId> {
        match self
            .execute_query(
                DaoType::SelectTableDomainById as i32,
                [table_id].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => wrapper.table_name_id.into_iter().next().ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} has no domain row"
                ))
            }),
            Err(err) => Err(err),
        }
    }

    pub async fn get_all_table_name_id_by_namespace(
        &self,
        namespace: &str,
    ) -> Result<Vec<TableNameId>> {
        match self
            .execute_query(
                DaoType::ListTableNameByNamespace as i32,
                namespace.to_string(),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.table_name_id),
            Err(e) => Err(e),
        }
    }

    /// Table names in `namespace` whose persisted properties mark them as
    /// IVM-internal. The catalog hides these from user SQL; the pg-wire
    /// session and the S3 proxy additionally fail closed for direct access.
    pub async fn get_ivm_internal_table_names(
        &self,
        namespace: &str,
    ) -> Result<Vec<String>> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let rows = pool
            .query(
                "select table_name from table_info \
                 where table_namespace = $1::TEXT \
                   and (coalesce(properties, '{}'::json) ->> 'lakesoul.ivm.internal') = 'true'",
                QueryType::RO,
                &[&namespace],
            )
            .await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    pub async fn get_all_namespace(&self) -> Result<Vec<Namespace>> {
        self.execute_query(DaoType::ListNamespaces as i32, String::new())
            .await
            .map(|wrapper| wrapper.namespace)
    }

    /// The PostgreSQL schemas registered for a LakeSoul namespace.
    ///
    /// The registry is PG-only: it lets an empty schema survive a reconnect
    /// and lets a new connection see a schema before its first table exists.
    /// A database that predates the registry migration reports no schemas
    /// instead of failing every catalog refresh.
    pub async fn list_pg_schemas(&self, namespace: &str) -> Result<Vec<String>> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let rows = match pool
            .query(
                "select schema_name from pg.schemas \
                 where schema_namespace = $1::TEXT order by schema_name",
                QueryType::RW,
                &[&namespace],
            )
            .await
        {
            Ok(rows) => rows,
            Err(LakeSoulMetaDataError::PostgresError(error))
                if error.code()
                    == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE) =>
            {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// The PostgreSQL schemas with the ownership and comment metadata the PG
    /// front end exposes through `pg_namespace` and `pg_description`.
    pub async fn list_pg_schema_infos(
        &self,
        namespace: &str,
    ) -> Result<Vec<PgSchemaInfo>> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let rows = match pool
            .query(
                "select schema_name, coalesce(creator, ''), coalesce(domain, 'public'),
                        comment
                 from pg.schemas
                 where schema_namespace = $1::TEXT order by schema_name",
                QueryType::RW,
                &[&namespace],
            )
            .await
        {
            Ok(rows) => rows,
            // A database that predates the comment column still exposes the
            // registry; the migration adds the column on the next upgrade.
            Err(LakeSoulMetaDataError::PostgresError(error))
                if error.code()
                    == Some(&tokio_postgres::error::SqlState::UNDEFINED_COLUMN) =>
            {
                let rows = pool
                    .query(
                        "select schema_name, coalesce(creator, ''),
                                coalesce(domain, 'public')
                         from pg.schemas
                         where schema_namespace = $1::TEXT order by schema_name",
                        QueryType::RW,
                        &[&namespace],
                    )
                    .await?;
                return Ok(rows
                    .iter()
                    .map(|row| PgSchemaInfo {
                        schema: row.get(0),
                        creator: row.get(1),
                        domain: row.get(2),
                        comment: None,
                    })
                    .collect());
            }
            Err(LakeSoulMetaDataError::PostgresError(error))
                if error.code()
                    == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE) =>
            {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        Ok(rows
            .iter()
            .map(|row| PgSchemaInfo {
                schema: row.get(0),
                creator: row.get(1),
                domain: row.get(2),
                comment: row.get(3),
            })
            .collect())
    }

    /// Update the namespace comment used by the implicit `public` schema.
    pub async fn update_namespace_comment(
        &self,
        namespace: &str,
        comment: Option<&str>,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let updated = pool
            .execute(
                "update namespace set comment = coalesce($2::TEXT, '') \
                 where namespace = $1::TEXT",
                QueryType::RW,
                &[&namespace, &comment],
            )
            .await?;
        Ok(updated > 0)
    }

    /// The names of the tables in non-public PostgreSQL schemas of a
    /// namespace, used only by the PG front end's snapshot listings.
    pub async fn list_pg_schema_tables(
        &self,
        namespace: &str,
    ) -> Result<Vec<(String, String)>> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let rows = pool
            .query(
                "select pg_schema, table_name from table_info \
                 where table_namespace = $1::TEXT and pg_schema <> 'public' \
                 order by pg_schema, table_name",
                QueryType::RW,
                &[&namespace],
            )
            .await?;
        Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
    }

    /// Register a PostgreSQL schema. Returns `true` when this call created
    /// the row, and `false` when it already existed.
    pub async fn create_pg_schema_if_not_exists(
        &self,
        namespace: &str,
        schema: &str,
        creator: &str,
        domain: &str,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let created = pool
            .execute(
                "insert into pg.schemas \
                   (schema_namespace, schema_name, creator, domain) \
                 values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT) \
                 on conflict do nothing",
                QueryType::RW,
                &[&namespace, &schema, &creator, &domain],
            )
            .await?;
        Ok(created > 0)
    }

    /// Remove a PostgreSQL schema registration. Returns `true` when a row was
    /// removed.
    pub async fn delete_pg_schema(&self, namespace: &str, schema: &str) -> Result<bool> {
        let pool = self.pooled_client();
        let pool = pool.lock().await.clone();
        let deleted = pool
            .execute(
                "delete from pg.schemas \
                 where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                QueryType::RW,
                &[&namespace, &schema],
            )
            .await?;
        Ok(deleted > 0)
    }

    pub async fn get_namespace_by_namespace(
        &self,
        namespace: &str,
    ) -> Result<Option<Namespace>> {
        match self
            .execute_query(
                DaoType::SelectNamespaceByNamespace as i32,
                [namespace].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) if wrapper.namespace.is_empty() => Ok(None),
            Ok(wrapper) => Ok(Some(wrapper.namespace[0].clone())),
            Err(err) => Err(err),
        }
    }

    pub async fn get_table_name_id_by_table_name(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<Option<TableNameId>> {
        match self
            .execute_query(
                DaoType::SelectTableNameIdByTableName as i32,
                [table_name, namespace].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) if wrapper.table_name_id.is_empty() => Ok(None),
            Ok(wrapper) => Ok(Some(wrapper.table_name_id[0].clone())),
            Err(err) => Err(err),
        }
    }

    pub async fn get_table_path_id_by_table_path(
        &self,
        table_path: &str,
    ) -> Result<Option<TablePathId>> {
        match self
            .execute_query(
                DaoType::SelectTablePathIdByTablePath as i32,
                [table_path].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => {
                if wrapper.table_path_id.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(wrapper.table_path_id[0].clone()))
                }
            }
            Err(err) => Err(err),
        }
    }

    pub async fn get_table_info_by_table_name(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<Option<TableInfo>> {
        match self
            .execute_query(
                DaoType::SelectTableInfoByTableNameAndNameSpace as i32,
                [table_name, namespace].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) if wrapper.table_info.is_empty() => Ok(None),
            Ok(wrapper) => Ok(Some(wrapper.table_info[0].clone())),
            Err(err) => Err(err),
        }
    }

    /// Every table of a namespace, across PostgreSQL schemas. PostgreSQL
    /// resolution uses this because non-public tables have no
    /// `table_name_id` row; other engines keep using the public-only
    /// namespace methods above.
    pub async fn list_table_infos_by_namespace(
        &self,
        namespace: &str,
    ) -> Result<Vec<TableInfo>> {
        match self
            .execute_query(
                DaoType::ListTableInfoByNamespace as i32,
                namespace.to_string(),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.table_info),
            Err(error) => Err(error),
        }
    }

    /// The tables of one PostgreSQL schema.
    pub async fn list_table_infos_by_schema(
        &self,
        namespace: &str,
        schema: &str,
    ) -> Result<Vec<TableInfo>> {
        match self
            .execute_query(
                DaoType::ListTableInfoByNamespaceAndSchema as i32,
                [namespace, schema].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.table_info),
            Err(error) => Err(error),
        }
    }

    /// Resolve one table by its PostgreSQL schema and name. `public` keeps
    /// using the shared `table_name_id` path; a custom schema has only the
    /// `table_info` row, by design.
    pub async fn get_table_info_by_schema_and_table_name(
        &self,
        table_name: &str,
        namespace: &str,
        schema: &str,
    ) -> Result<Option<TableInfo>> {
        if schema == crate::PUBLIC_PG_SCHEMA {
            return self
                .get_table_info_by_table_name(table_name, namespace)
                .await;
        }
        Ok(self
            .list_table_infos_by_schema(namespace, schema)
            .await?
            .into_iter()
            .find(|table| table.table_name.eq_ignore_ascii_case(table_name)))
    }

    pub async fn get_table_info_by_table_path(
        &self,
        table_path: &str,
    ) -> Result<Option<TableInfo>> {
        match self
            .execute_query(
                DaoType::SelectTableInfoByTablePath as i32,
                table_path.to_string(),
            )
            .await
        {
            Ok(wrapper) if wrapper.table_info.is_empty() => Ok(None),
            Ok(wrapper) => Ok(Some(wrapper.table_info[0].clone())),
            Err(err) => Err(err),
        }
    }

    pub async fn get_table_info_by_table_id(
        &self,
        table_id: &str,
    ) -> Result<Option<TableInfo>> {
        match self
            .execute_query(
                DaoType::SelectTableInfoByTableId as i32,
                table_id.to_string(),
            )
            .await
        {
            Ok(wrapper) if wrapper.table_info.is_empty() => Ok(None),
            Ok(wrapper) => Ok(Some(wrapper.table_info[0].clone())),
            Err(err) => Err(err),
        }
    }

    /// Freeze one partition's snapshot at a published partition version.
    ///
    /// Read-only and primary-only, like [`Self::vector_batch_metadata`]. When
    /// `version` is not an exact published version the closest earlier version
    /// is used; the actual version is reported in `partitions[0].version`.
    /// Returns `None` when the table is missing or the partition has no version
    /// at or before `version`. Missing commit descriptors fail with a snapshot
    /// conflict so callers (e.g. bounded vector catch-up) can fall back to the
    /// full head path instead of publishing a partial proof.
    pub async fn vector_partition_snapshot_at_version(
        &self,
        table_id: &str,
        partition_desc: &str,
        version: i32,
    ) -> Result<Option<VectorBatchMetadata>> {
        self.vector_index_catalog().ensure_tables().await?;
        let client = self.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let Some(table_row) = tx
            .query_opt(
                "select table_id, table_name, table_path, table_schema, \
                    table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash, \
                    properties, partitions, table_namespace, domain, creator, pg_schema \
             from table_info where table_id = $1",
                &[&table_id],
            )
            .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let table_info = table_info_from_row(&table_row);
        let Some(row) = tx
            .query_opt(
                "select table_id, partition_desc, version, commit_op, snapshot, \
                        timestamp, expression, domain, pinned \
                 from partition_info where table_id = $1 and partition_desc = $2 \
                    and version <= $3 order by version desc limit 1",
                &[&table_id, &partition_desc, &version],
            )
            .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let (partition, ids) = partition_info_from_row(&row)?;
        let commits =
            load_commit_infos(&tx, table_id, &partition.partition_desc, &ids).await?;
        let data_files = active_files_from_commits(&commits, &partition)?;
        tx.commit().await?;
        Ok(Some(VectorBatchMetadata {
            table_info,
            partitions: vec![partition],
            data_files,
            index_views: HashMap::new(),
        }))
    }

    /// Freeze properties/schema, latest partition snapshots, their active
    /// files, and current non-dropped vector commits in one primary snapshot.
    /// This does not use metadata TTL caches or a read replica. Index object
    /// access must subsequently pin these exact commit IDs atomically.
    pub async fn vector_batch_metadata(
        &self,
        table_id: &str,
    ) -> Result<Option<VectorBatchMetadata>> {
        self.vector_index_catalog().ensure_tables().await?;
        let client = self.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let Some(row) = tx
            .query_opt(
                "select table_id, table_name, table_path, table_schema, \
                    table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash, \
                    properties, partitions, table_namespace, domain, creator, pg_schema \
             from table_info where table_id = $1",
                &[&table_id],
            )
            .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let table_info = TableInfo {
            table_id: row.get(0),
            table_name: row.get(1),
            table_path: row.get(2),
            table_schema: row.get(3),
            table_schema_arrow_ipc: row.get::<_, Option<Vec<u8>>>(4).unwrap_or_default(),
            table_schema_arrow_ipc_json_hash: row
                .get::<_, Option<String>>(5)
                .unwrap_or_default(),
            properties: row.get::<_, serde_json::Value>(6).to_string(),
            partitions: row.get(7),
            table_namespace: row.get(8),
            domain: row.get(9),
            creator: row.get::<_, Option<String>>(10).unwrap_or_default(),
            pg_schema: row
                .get::<_, Option<String>>(11)
                .filter(|schema| !schema.is_empty())
                .filter(|schema| schema != crate::PUBLIC_PG_SCHEMA)
                .unwrap_or_default(),
        };
        let rows = tx.query(
            "select distinct on (partition_desc) table_id, partition_desc, version, \
                    commit_op, snapshot, timestamp, expression, domain, pinned \
             from partition_info where table_id = $1 order by partition_desc, version desc",
            &[&table_id],
        ).await?;
        let mut partitions = Vec::with_capacity(rows.len());
        let mut data_files = Vec::new();
        for row in rows {
            let (partition, ids) = partition_info_from_row(&row)?;
            let commits =
                load_commit_infos(&tx, table_id, &partition.partition_desc, &ids).await?;
            data_files.extend(active_files_from_commits(&commits, &partition)?);
            partitions.push(partition);
        }
        let index_views =
            crate::index_catalog::table_views_in_snapshot(&tx, &table_info.table_path)
                .await?;
        tx.commit().await?;
        Ok(Some(VectorBatchMetadata {
            table_info,
            partitions,
            data_files,
            index_views,
        }))
    }

    /// Read the compact head of a vector batch table (see [`VectorBatchHeads`]).
    ///
    /// One short read-only transaction: table identity, partition versions and
    /// the current commit of every vector shard, without the segment JSON lists
    /// that make [`Self::vector_batch_metadata`] expensive on long indexes.
    pub async fn vector_batch_heads(
        &self,
        table_id: &str,
    ) -> Result<Option<VectorBatchHeads>> {
        let client = self.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RO).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let Some(row) = tx
            .query_opt(
                "select table_path, properties, table_schema,                     table_schema_arrow_ipc_json_hash                  from table_info where table_id = $1",
                &[&table_id],
            )
            .await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        let table_path: String = row.get(0);
        let properties: serde_json::Value = row.get(1);
        let table_schema: String = row.get(2);
        let schema_hash: Option<String> = row.get(3);
        let epoch = match properties.get("vector_index_epoch") {
            None => 0,
            Some(serde_json::Value::Number(number)) => {
                number.as_i64().unwrap_or_default()
            }
            Some(serde_json::Value::String(raw)) => {
                raw.parse::<i64>().unwrap_or_default()
            }
            Some(_) => 0,
        };
        let available = match properties
            .get("vector_index_available")
            .and_then(serde_json::Value::as_bool)
        {
            Some(flag) => flag,
            None => {
                let deferred = ["vector_index_maintenance", "index_maintenance"]
                    .iter()
                    .filter_map(|key| {
                        properties.get(*key).and_then(serde_json::Value::as_str)
                    })
                    .any(|mode| mode.eq_ignore_ascii_case("deferred"));
                !deferred
            }
        };
        let partitions = tx
            .query(
                "select distinct on (partition_desc) partition_desc, version                  from partition_info where table_id = $1                  order by partition_desc, version desc",
                &[&table_id],
            )
            .await?
            .into_iter()
            .map(|row| (row.get::<_, String>(0), row.get::<_, i32>(1)))
            .collect::<Vec<_>>();
        let prefix_root = format!(
            "{}/_vector_index/",
            crate::index_catalog::normalize_index_prefix(&table_path)
        );
        let rows = tx
            .query(
                "select s.index_prefix, c.commit_id, c.generation, c.version,                     c.mutation_head, c.mutation_records                  from public.index_shard s join lateral (                     select commit_id, generation, version, mutation_head,                         mutation_records                     from public.index_commit ci                     where ci.shard_id = s.shard_id and ci.superseded_at is null                     order by ci.generation desc, ci.version desc limit 1                  ) c on true                  where s.kind = 'vector'                    and left(s.index_prefix, length($1)) = $1",
                &[&prefix_root],
            )
            .await?;
        let mut shards = std::collections::BTreeMap::new();
        for row in rows {
            shards.insert(
                row.get::<_, String>(0),
                VectorBatchShardHead {
                    commit_id: row.get(1),
                    generation: u64::try_from(row.get::<_, i64>(2)).unwrap_or_default(),
                    version: u64::try_from(row.get::<_, i64>(3)).unwrap_or_default(),
                    mutation_head: row.get(4),
                    mutation_records: u32::try_from(row.get::<_, i32>(5))
                        .unwrap_or_default(),
                },
            );
        }
        tx.commit().await?;
        Ok(Some(VectorBatchHeads {
            table_id: table_id.to_string(),
            table_path,
            schema_identity: schema_hash.unwrap_or(table_schema),
            epoch,
            available,
            partitions,
            shards,
        }))
    }

    pub async fn get_data_files_by_table_name(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<Vec<String>> {
        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?;
        if let Some(table_info) = table_info {
            self.get_data_files_by_table_id(table_info.table_id.as_str())
                .await
        } else {
            Err(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' not found",
                table_name
            )))
        }
    }

    /// The active data files of one table, identified by its unique
    /// `table_id`.
    ///
    /// PostgreSQL custom schemas make `(table_name, namespace)` ambiguous:
    /// `public.t` and `marts.t` are different tables. Index maintenance and
    /// rebuild paths carry the `TableInfo` they resolved from the catalog and
    /// use this lookup instead of re-resolving by name.
    pub async fn get_data_files_by_table_id(
        &self,
        table_id: &str,
    ) -> Result<Vec<String>> {
        let partition_list = self.get_all_partition_info(table_id).await?;
        debug!("{} 's partition_list: {:?}", table_id, partition_list);
        self.get_data_files_of_partitions(partition_list).await
    }

    pub async fn get_data_files_of_partitions(
        &self,
        partition_list: Vec<PartitionInfo>,
    ) -> Result<Vec<String>> {
        let mut data_files = Vec::<String>::new();
        for partition_info in &partition_list {
            let _data_file_list = self
                .get_data_files_of_single_partition(partition_info)
                .await?;
            data_files.extend_from_slice(&_data_file_list);
        }
        Ok(data_files)
    }

    pub async fn get_data_files_of_single_partition(
        &self,
        partition_info: &PartitionInfo,
    ) -> Result<Vec<String>> {
        let data_commit_info_list = self
            .get_data_commit_info_of_single_partition(partition_info, true)
            .await?;
        Ok(active_data_files(&data_commit_info_list))
    }

    /// Enumerate the active data files described by the selected snapshot of
    /// `partition_info`.
    ///
    /// Only the commit ids in `partition_info.snapshot` are read, so the result
    /// never reflects a later partition version. File operations are replayed
    /// in commit order with the same delete-then-add semantics as
    /// [`MetaDataClient::get_data_files_of_single_partition`], and each
    /// surviving add keeps its recorded size, `file_exist_cols`, partition
    /// description and commit timestamp. A recorded size `<= 0` means the
    /// writer did not know the size; callers must not treat it as known.
    ///
    /// Every referenced commit must still exist. Losing any descriptor fails
    /// with a snapshot conflict instead of returning a partial relation.
    pub async fn get_data_file_infos_of_single_partition(
        &self,
        partition_info: &PartitionInfo,
    ) -> Result<Vec<DataFileInfo>> {
        let data_commit_info_list = self
            .get_data_commit_info_of_single_partition(partition_info, true)
            .await?;
        Ok(active_added_files(&data_commit_info_list))
    }

    /// Approximate compressed bytes of the table's currently active files.
    ///
    /// Two primary metadata queries resolve the latest partition snapshots
    /// and then only the commits they reference, replaying file operations in
    /// commit order like [`active_files_from_commits`].  This keeps optimizer
    /// cardinality hints independent of partition count instead of issuing one
    /// query per partition.
    pub async fn active_file_size_hint(&self, table_id: &str) -> Result<u64> {
        let client = self.client.lock().await.primary_only();
        let partitions = client
            .query(
                "select distinct on (partition_desc) partition_desc, snapshot \
                 from partition_info \
                 where table_id = $1 \
                 order by partition_desc, version desc",
                QueryType::RO,
                &[&table_id],
            )
            .await?;
        let mut latest: Vec<(String, Vec<uuid::Uuid>)> =
            Vec::with_capacity(partitions.len());
        let mut commit_ids: Vec<uuid::Uuid> = Vec::new();
        let mut seen_ids = HashSet::new();
        for row in partitions {
            let partition: String = row.try_get(0)?;
            let snapshot: Vec<uuid::Uuid> = row.try_get(1)?;
            for id in &snapshot {
                if seen_ids.insert(*id) {
                    commit_ids.push(*id);
                }
            }
            latest.push((partition, snapshot));
        }
        if commit_ids.is_empty() {
            return Ok(0);
        }
        let commits = client
            .query(
                "select partition_desc, commit_id, file_ops \
                 from data_commit_info \
                 where table_id = $1 and commit_id = any($2)",
                QueryType::RO,
                &[&table_id, &commit_ids],
            )
            .await?;
        let mut operations: HashMap<(String, uuid::Uuid), Vec<DataFileOp>> =
            HashMap::with_capacity(commits.len());
        for row in commits {
            let partition: String = row.try_get(0)?;
            let commit_id: uuid::Uuid = row.try_get(1)?;
            let ops: Vec<DataFileOp> = row.try_get(2)?;
            operations.insert((partition, commit_id), ops);
        }
        let mut total = 0u64;
        for (partition, snapshot) in latest {
            let mut deleted: HashSet<String> = HashSet::new();
            for commit_id in snapshot.iter().rev() {
                let ops = operations
                    .get(&(partition.clone(), *commit_id))
                    .ok_or_else(|| {
                        LakeSoulMetaDataError::CommitConflict(format!(
                            "partition snapshot '{table_id}'/{partition} references \
                             missing data commit {commit_id}"
                        ))
                    })?;
                for operation in ops.iter().rev() {
                    if operation.file_op == "del" {
                        deleted.insert(operation.path.clone());
                    } else if operation.file_op == "add"
                        && !deleted.contains(&operation.path)
                        && operation.size > 0
                    {
                        total = total.saturating_add(operation.size as u64);
                    }
                }
            }
        }
        Ok(total)
    }

    async fn get_data_commit_info_of_single_partition(
        &self,
        partition_info: &PartitionInfo,
        require_complete: bool,
    ) -> Result<Vec<DataCommitInfo>> {
        if partition_info.snapshot.is_empty() {
            return Ok(Vec::new());
        }
        let table_id = &partition_info.table_id;
        let partition_desc = &partition_info.partition_desc;
        let joined_commit_id = &partition_info
            .snapshot
            .iter()
            .map(|commit_id| format!("{:0>16x}{:0>16x}", commit_id.high, commit_id.low))
            .collect::<Vec<String>>()
            .join("");
        let joined_string = [
            table_id.as_str(),
            partition_desc.as_str(),
            joined_commit_id.as_str(),
        ]
        .join(PARAM_DELIM);
        match self
            .execute_query(
                DaoType::ListDataCommitInfoByTableIdAndPartitionDescAndCommitList as i32,
                joined_string,
            )
            .await
        {
            Ok(wrapper) => {
                // Replaying only the surviving commits would fabricate a
                // different relation (or UPDATE 0) after DROP/GC invalidates
                // a captured snapshot. Fail instead of silently losing rows.
                if require_complete {
                    let found = wrapper
                        .data_commit_info
                        .iter()
                        .filter_map(|commit| commit.commit_id.as_ref())
                        .map(|id| (id.high, id.low))
                        .collect::<HashSet<_>>();
                    if partition_info
                        .snapshot
                        .iter()
                        .any(|id| !found.contains(&(id.high, id.low)))
                    {
                        return Err(LakeSoulMetaDataError::CommitConflict(format!(
                            "snapshot commits disappeared for table {table_id} \
                             partition {partition_desc} version {}; retry the statement",
                            partition_info.version
                        )));
                    }
                }
                Ok(wrapper.data_commit_info)
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_schema_by_table_name(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<String> {
        let table_info = self
            .get_table_info_by_table_name(table_name, namespace)
            .await?;
        if let Some(table_info) = table_info {
            Ok(table_info.table_schema)
        } else {
            Err(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' not found",
                table_name
            )))
        }
    }

    pub async fn get_all_partition_info(
        &self,
        table_id: &str,
    ) -> Result<Vec<PartitionInfo>> {
        match self
            .execute_query(DaoType::ListPartitionByTableId as i32, table_id.to_string())
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info),
            Err(e) => Err(e),
        }
    }

    /// Get the latest version of every partition of the table at or before `as_of_ms`.
    ///
    /// `as_of_ms` is compared against `partition_info.timestamp`, which is the
    /// PostgreSQL wall clock (milliseconds) at which the partition version row was
    /// inserted. Partitions created after `as_of_ms` are not returned.
    pub async fn get_all_partition_info_as_of(
        &self,
        table_id: &str,
        as_of_ms: i64,
    ) -> Result<Vec<PartitionInfo>> {
        match self
            .execute_query(
                DaoType::ListPartitionByTableIdAndTimestamp as i32,
                [table_id, &as_of_ms.to_string()].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info),
            Err(e) => Err(e),
        }
    }

    /// Get the latest version of one partition at or before `as_of_ms`.
    ///
    /// Returns `None` when the partition has no version committed at or before
    /// `as_of_ms`. See [`MetaDataClient::get_all_partition_info_as_of`] for the
    /// meaning of `as_of_ms`.
    pub async fn get_partition_info_as_of(
        &self,
        table_id: &str,
        partition_desc: &str,
        as_of_ms: i64,
    ) -> Result<Option<PartitionInfo>> {
        match self
            .execute_query(
                DaoType::SelectOnePartitionVersionByTableIdAndDescAndTimestamp as i32,
                [table_id, partition_desc, &as_of_ms.to_string()].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info.into_iter().next()),
            Err(e) => Err(e),
        }
    }

    /// Get one exact historical version of a partition.
    ///
    /// Returns `None` when there is no row for `(table_id, partition_desc, version)`.
    pub async fn get_partition_info_by_version(
        &self,
        table_id: &str,
        partition_desc: &str,
        version: i32,
    ) -> Result<Option<PartitionInfo>> {
        match self
            .execute_query(
                DaoType::SelectPartitionVersionByTableIdAndDescAndVersion as i32,
                [table_id, partition_desc, &version.to_string()].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info.into_iter().next()),
            Err(e) => Err(e),
        }
    }

    /// Freeze the current partition versions into a new, immutable snapshot.
    pub async fn create_snapshot(
        &self,
        table_id: &str,
        description: &str,
    ) -> Result<SnapshotInfo> {
        let wrapper = self
            .execute_query(
                DaoType::CreateSnapshot as i32,
                [table_id, description].join(PARAM_DELIM),
            )
            .await?;
        wrapper.snapshot_info.into_iter().next().ok_or_else(|| {
            LakeSoulMetaDataError::Internal("create snapshot returned no row".into())
        })
    }

    /// Freeze the partition versions committed at or before `as_of_ms` into a
    /// new immutable snapshot.
    pub async fn create_snapshot_as_of(
        &self,
        table_id: &str,
        description: &str,
        as_of_ms: i64,
    ) -> Result<SnapshotInfo> {
        let wrapper = self
            .execute_query(
                DaoType::CreateSnapshotAsOf as i32,
                [table_id, description, &as_of_ms.to_string()].join(PARAM_DELIM),
            )
            .await?;
        wrapper.snapshot_info.into_iter().next().ok_or_else(|| {
            LakeSoulMetaDataError::Internal(
                "create snapshot as of returned no row".into(),
            )
        })
    }

    /// All immutable snapshots of a table.
    pub async fn list_snapshots(&self, table_id: &str) -> Result<Vec<SnapshotInfo>> {
        let wrapper = self
            .execute_query(DaoType::ListSnapshotsByTableId as i32, table_id.to_string())
            .await?;
        Ok(wrapper.snapshot_info)
    }

    /// Attach a readable name to a snapshot.
    pub async fn create_tag(
        &self,
        table_id: &str,
        tag: &str,
        snapshot_id: i64,
    ) -> Result<SnapshotTagInfo> {
        let wrapper = self
            .execute_query(
                DaoType::CreateTag as i32,
                [table_id, tag, &snapshot_id.to_string()].join(PARAM_DELIM),
            )
            .await?;
        wrapper.snapshot_tag_info.into_iter().next().ok_or_else(|| {
            LakeSoulMetaDataError::Internal("create tag returned no row".into())
        })
    }

    /// All tags of a table, with the snapshot each one pins.
    pub async fn list_tags(&self, table_id: &str) -> Result<Vec<SnapshotTagInfo>> {
        let wrapper = self
            .execute_query(DaoType::ListTagsByTableId as i32, table_id.to_string())
            .await?;
        Ok(wrapper.snapshot_tag_info)
    }

    /// Remove a tag only; the snapshot it pinned stays immutable.
    pub async fn drop_tag(
        &self,
        table_id: &str,
        tag: &str,
    ) -> Result<Option<SnapshotTagInfo>> {
        let wrapper = self
            .execute_query(
                DaoType::DropTagByTableIdAndTag as i32,
                [table_id, tag].join(PARAM_DELIM),
            )
            .await?;
        Ok(wrapper.snapshot_tag_info.into_iter().next())
    }

    /// Remove a snapshot and unpin its commits. Callers must first check that
    /// no tag or manifest still references it.
    pub async fn drop_snapshot(
        &self,
        table_id: &str,
        snapshot_id: i64,
    ) -> Result<Option<SnapshotInfo>> {
        let wrapper = self
            .execute_query(
                DaoType::DropSnapshot as i32,
                [table_id, &snapshot_id.to_string()].join(PARAM_DELIM),
            )
            .await?;
        Ok(wrapper.snapshot_info.into_iter().next())
    }

    /// Read the partition commits frozen into a snapshot.
    ///
    /// A snapshot stores `(partition_desc, version, commit_id)` rows; reading
    /// that version of every partition gives the table as it was when the
    /// snapshot was created (see [`Self::get_partition_infos_at_snapshot`]).
    pub async fn get_snapshot_commits(
        &self,
        table_id: &str,
        snapshot_id: i64,
    ) -> Result<Vec<SnapshotCommitInfo>> {
        match self
            .execute_query(
                DaoType::ListSnapshotCommitsBySnapshot as i32,
                [table_id, &snapshot_id.to_string()].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.snapshot_commit_info),
            Err(e) => Err(e),
        }
    }

    /// Resolve a tag to the snapshot id it pins.
    pub async fn get_tag_snapshot_id(
        &self,
        table_id: &str,
        tag: &str,
    ) -> Result<Option<i64>> {
        match self
            .execute_query(
                DaoType::SelectTagByTableIdAndTag as i32,
                [table_id, tag].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper
                .snapshot_tag_info
                .into_iter()
                .next()
                .map(|info: SnapshotTagInfo| info.snapshot_id)),
            Err(e) => Err(e),
        }
    }

    /// Partition versions frozen into a snapshot.
    ///
    /// The returned [`PartitionInfo`] rows are the historical rows of that
    /// exact version, so a reader built from them sees the table as of the
    /// snapshot instead of the latest commit.
    pub async fn get_partition_infos_at_snapshot(
        &self,
        table_id: &str,
        snapshot_id: i64,
    ) -> Result<Vec<PartitionInfo>> {
        let commits = self.get_snapshot_commits(table_id, snapshot_id).await?;
        let mut partitions = Vec::with_capacity(commits.len());
        // A snapshot_commit row exists per commit id, but several commit ids
        // can belong to one partition version. Returning that version twice
        // would make a scan schedule the same files twice. Keep one
        // PartitionInfo per (partition_desc, version), as the snapshot's
        // frozen view intends.
        let mut seen = std::collections::HashSet::new();
        for commit in commits {
            if !seen.insert((commit.partition_desc.clone(), commit.version)) {
                continue;
            }
            if let Some(info) = self
                .get_partition_info_by_version(
                    table_id,
                    &commit.partition_desc,
                    commit.version,
                )
                .await?
            {
                partitions.push(info);
            }
        }
        Ok(partitions)
    }

    /// Partition versions pinned by a tag's snapshot.
    pub async fn get_partition_infos_by_tag(
        &self,
        table_id: &str,
        tag: &str,
    ) -> Result<Vec<PartitionInfo>> {
        let snapshot_id =
            self.get_tag_snapshot_id(table_id, tag)
                .await?
                .ok_or_else(|| {
                    LakeSoulMetaDataError::NotFound(format!(
                        "tag '{tag}' does not exist for table '{table_id}'"
                    ))
                })?;
        self.get_partition_infos_at_snapshot(table_id, snapshot_id)
            .await
    }

    async fn get_partition_versions_in_range(
        &self,
        table_id: &str,
        partition_desc: &str,
        from_version_inclusive: i64,
        to_version_inclusive: i64,
    ) -> Result<Vec<PartitionInfo>> {
        if to_version_inclusive < from_version_inclusive {
            return Ok(Vec::new());
        }
        match self
            .execute_query(
                DaoType::ListPartitionVersionByTableIdAndPartitionDescAndVersionRange
                    as i32,
                [
                    table_id,
                    partition_desc,
                    &clamp_version(from_version_inclusive).to_string(),
                    &clamp_version(to_version_inclusive).to_string(),
                ]
                .join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info),
            Err(e) => Err(e),
        }
    }

    /// Read the changelog of one partition over the version window
    /// `(from_version_exclusive, to_version_inclusive]`.
    ///
    /// The window is consumed by partition version instead of wall-clock time so
    /// that millisecond timestamp collisions cannot skip or duplicate commits.
    /// The returned files mirror the JVM incremental read
    /// (`DataOperation.getSinglePartitionIncrementalDataInfos`):
    ///
    /// * append/merge snapshots are accumulated and subtracted against the
    ///   baseline snapshot at `from_version_exclusive`;
    /// * a compaction output (`snapshot[0]` of a compaction version) is excluded
    ///   because compaction is not changelog, while `snapshot[1..]` (concurrent
    ///   appends) is kept.  A later append snapshot contains the cumulative
    ///   commit set, so the compaction output is removed from the final id set
    ///   instead of only from the compaction version itself;
    /// * `del` file operations only suppress an earlier `add` of the same path.
    ///
    /// Two behaviours deliberately differ from the JVM implementation: an update
    /// commit inside the window (or a missing baseline) sets
    /// [`PartitionChangelog::requires_rebuild`] instead of silently returning no
    /// files, and a delete commit is surfaced through
    /// [`PartitionChangelog::partition_deleted`].
    pub async fn get_partition_changelog(
        &self,
        table_id: &str,
        partition_desc: &str,
        from_version_exclusive: i64,
        to_version_inclusive: i64,
    ) -> Result<PartitionChangelog> {
        let mut changelog = PartitionChangelog {
            partition_desc: partition_desc.to_string(),
            to_version: from_version_exclusive,
            ..Default::default()
        };

        let baseline = if from_version_exclusive >= 0 {
            self.get_partition_info_by_version(
                table_id,
                partition_desc,
                clamp_version(from_version_exclusive),
            )
            .await?
        } else {
            None
        };
        if let Some(baseline) = &baseline {
            changelog.to_timestamp = baseline.timestamp;
        }

        let lower = from_version_exclusive.saturating_add(1).max(0);
        let window = self
            .get_partition_versions_in_range(
                table_id,
                partition_desc,
                lower,
                to_version_inclusive,
            )
            .await?;

        if window.is_empty() {
            if baseline.is_none() && from_version_exclusive >= 0 {
                let latest = self
                    .get_partition_info_by_table_id_and_partition_list(
                        table_id,
                        &[partition_desc.to_string()],
                    )
                    .await?
                    .into_iter()
                    .next();
                match latest {
                    Some(latest) => {
                        // History below the cursor is gone: the diff cannot be trusted.
                        changelog.requires_rebuild = true;
                        changelog.to_timestamp = latest.timestamp;
                    }
                    None => changelog.partition_deleted = true,
                }
            }
            return Ok(changelog);
        }

        if baseline.is_none() && from_version_exclusive >= 0 {
            // Report the window bound for observability, then ask for a rebuild.
            let last = window.last().expect("window is not empty");
            changelog.to_version = i64::from(last.version);
            changelog.to_timestamp = last.timestamp;
            changelog.requires_rebuild = true;
            return Ok(changelog);
        }

        let mut added_ids: Vec<entity::Uuid> = Vec::new();
        let mut seen_ids: HashSet<(u64, u64)> = HashSet::new();
        let mut compaction_ids: HashSet<(u64, u64)> = HashSet::new();
        for row in &window {
            let commit_op = row.commit_op();
            if commit_op == CommitOp::UpdateCommit {
                changelog.requires_rebuild = true;
            }
            if commit_op == CommitOp::DeleteCommit && row.snapshot.is_empty() {
                changelog.partition_deleted = true;
            }
            let snapshot_ids = if commit_op == CommitOp::CompactionCommit {
                // snapshot[0] is the compaction output, everything after it is a
                // concurrently appended commit that must stay in the changelog.
                // Later append snapshots are cumulative and repeat the output,
                // so remember it and drop it from the final id set.
                if let Some(output) = row.snapshot.first() {
                    compaction_ids.insert((output.high, output.low));
                }
                row.snapshot.get(1..).unwrap_or_default()
            } else {
                row.snapshot.as_slice()
            };
            for id in snapshot_ids {
                push_unique_uuid(&mut added_ids, &mut seen_ids, id);
            }
            changelog.to_version = i64::from(row.version);
            changelog.to_timestamp = row.timestamp;
        }

        if changelog.requires_rebuild || changelog.partition_deleted {
            // A partial window must never be applied as a changelog.
            return Ok(changelog);
        }

        if let Some(baseline) = &baseline {
            let baseline_ids = baseline
                .snapshot
                .iter()
                .map(|id| (id.high, id.low))
                .collect::<HashSet<_>>();
            added_ids.retain(|id| !baseline_ids.contains(&(id.high, id.low)));
        }
        exclude_compaction_outputs(&mut added_ids, &compaction_ids);

        if !added_ids.is_empty() {
            let snapshot = PartitionInfo {
                table_id: table_id.to_string(),
                partition_desc: partition_desc.to_string(),
                snapshot: added_ids,
                ..Default::default()
            };
            let commits = self
                .get_data_commit_info_of_single_partition(&snapshot, true)
                .await?;
            changelog.added_files = active_added_files(&commits);
        }

        Ok(changelog)
    }

    /// Read the changelog of one partition, or of every current partition when
    /// `partition_desc` is `None`.
    ///
    /// When `partition_desc` is `None` the same `from_version_exclusive` is used
    /// for every partition and each partition's window is capped at its latest
    /// version. Partitions dropped through a delete commit are only reported when
    /// their `partition_desc` is requested explicitly.
    pub async fn get_incremental_files(
        &self,
        table_id: &str,
        partition_desc: Option<&str>,
        from_version_exclusive: i64,
        to_version_inclusive: i64,
    ) -> Result<IncrementalWindow> {
        let changelogs = match partition_desc {
            Some(partition_desc) => vec![
                self.get_partition_changelog(
                    table_id,
                    partition_desc,
                    from_version_exclusive,
                    to_version_inclusive,
                )
                .await?,
            ],
            None => {
                let latest_partitions = self.get_all_partition_info(table_id).await?;
                let mut changelogs = Vec::with_capacity(latest_partitions.len());
                for partition in latest_partitions {
                    changelogs.push(
                        self.get_partition_changelog(
                            table_id,
                            &partition.partition_desc,
                            from_version_exclusive,
                            to_version_inclusive.min(i64::from(partition.version)),
                        )
                        .await?,
                    );
                }
                changelogs
            }
        };
        Ok(IncrementalWindow::from_partitions(changelogs))
    }

    /// The changelog of every changed partition of a table, from per-partition
    /// cursors, in one table-level scan.
    ///
    /// One query fetches the partition versions of every changed partition
    /// (including the version each cursor sits on) and one fetches the data
    /// commits they reference, instead of one pair of queries per partition.
    /// `from_versions` maps a partition description to the exclusive cursor
    /// version (`-1` when the partition starts at the window); partitions with
    /// no entry are read from the beginning and partitions whose current
    /// version is not newer than their cursor are skipped.
    pub async fn get_table_changelog(
        &self,
        table_id: &str,
        from_versions: &HashMap<String, i64>,
    ) -> Result<IncrementalWindow> {
        self.get_table_changelog_bounded(table_id, from_versions, None)
            .await
    }

    /// The changelog of a table from `from_versions` up to explicit
    /// `to_versions`, one upper bound per partition.
    ///
    /// This is how an IVM refresh reconstructs the exact window of a pending
    /// epoch: files committed after the failed attempt must not be folded
    /// into the replayed window.  Partitions that are not listed in
    /// `to_versions` are ignored, and a version that has no changelog row up
    /// to the bound reports `requires_rebuild`.
    pub async fn get_table_changelog_up_to(
        &self,
        table_id: &str,
        from_versions: &HashMap<String, i64>,
        to_versions: &HashMap<String, i64>,
    ) -> Result<IncrementalWindow> {
        self.get_table_changelog_bounded(table_id, from_versions, Some(to_versions))
            .await
    }

    async fn get_table_changelog_bounded(
        &self,
        table_id: &str,
        from_versions: &HashMap<String, i64>,
        to_versions: Option<&HashMap<String, i64>>,
    ) -> Result<IncrementalWindow> {
        let partitions = self.get_all_partition_info(table_id).await?;
        let changed = partitions
            .iter()
            .filter(|partition| {
                let from_version = from_versions
                    .get(&partition.partition_desc)
                    .copied()
                    .unwrap_or(-1);
                match to_versions {
                    Some(to_versions) => to_versions
                        .get(&partition.partition_desc)
                        .is_some_and(|to_version| *to_version > from_version),
                    None => i64::from(partition.version) > from_version,
                }
            })
            .cloned()
            .collect::<Vec<_>>();
        if changed.is_empty() {
            return Ok(IncrementalWindow::default());
        }

        let min_from = changed
            .iter()
            .map(|partition| {
                from_versions
                    .get(&partition.partition_desc)
                    .copied()
                    .unwrap_or(-1)
            })
            .min()
            .unwrap_or(-1);
        let rows = self
            .execute_query(
                DaoType::ListPartitionVersionsByTableIdAndMinVersion as i32,
                [table_id, &min_from.to_string()].join(PARAM_DELIM),
            )
            .await?
            .partition_info;
        let mut rows_by_partition: HashMap<String, Vec<PartitionInfo>> = HashMap::new();
        for row in rows {
            rows_by_partition
                .entry(row.partition_desc.clone())
                .or_default()
                .push(row);
        }

        let mut changelogs = Vec::with_capacity(changed.len());
        // `(changelog index, commit ids)` of the partitions that need files.
        let mut pending: Vec<(usize, Vec<entity::Uuid>)> = Vec::new();
        for partition in &changed {
            let from_version = from_versions
                .get(&partition.partition_desc)
                .copied()
                .unwrap_or(-1);
            let upper_version = to_versions
                .and_then(|to_versions| to_versions.get(&partition.partition_desc))
                .copied()
                .unwrap_or(i64::from(partition.version));
            let mut changelog = PartitionChangelog {
                partition_desc: partition.partition_desc.clone(),
                to_version: from_version,
                ..Default::default()
            };
            let empty = Vec::new();
            let partition_rows = rows_by_partition
                .get(&partition.partition_desc)
                .unwrap_or(&empty);
            let baseline = if from_version >= 0 {
                partition_rows
                    .iter()
                    .find(|row| i64::from(row.version) == from_version)
                    .cloned()
            } else {
                None
            };
            if let Some(baseline) = &baseline {
                changelog.to_timestamp = baseline.timestamp;
            }
            let window = partition_rows
                .iter()
                .filter(|row| {
                    i64::from(row.version) > from_version
                        && i64::from(row.version) <= upper_version
                })
                .cloned()
                .collect::<Vec<_>>();

            if window.is_empty() {
                if baseline.is_none() && from_version >= 0 {
                    // History below the cursor is gone: the diff cannot be
                    // trusted, so report the bound and ask for a rebuild.
                    changelog.requires_rebuild = true;
                    changelog.to_version = upper_version;
                    changelog.to_timestamp = partition.timestamp;
                }
                changelogs.push(changelog);
                continue;
            }
            if baseline.is_none() && from_version >= 0 {
                let last = window.last().expect("window is not empty");
                changelog.to_version = upper_version;
                changelog.to_timestamp = last.timestamp;
                changelog.requires_rebuild = true;
                changelogs.push(changelog);
                continue;
            }

            let mut added_ids: Vec<entity::Uuid> = Vec::new();
            let mut seen_ids: HashSet<(u64, u64)> = HashSet::new();
            let mut compaction_ids: HashSet<(u64, u64)> = HashSet::new();
            for row in &window {
                let commit_op = row.commit_op();
                if commit_op == CommitOp::UpdateCommit {
                    changelog.requires_rebuild = true;
                }
                if commit_op == CommitOp::DeleteCommit && row.snapshot.is_empty() {
                    changelog.partition_deleted = true;
                }
                let snapshot_ids = if commit_op == CommitOp::CompactionCommit {
                    // snapshot[0] is the compaction output, everything after it
                    // is a concurrently appended commit that must stay.  A
                    // later append snapshot is cumulative and repeats it.
                    if let Some(output) = row.snapshot.first() {
                        compaction_ids.insert((output.high, output.low));
                    }
                    row.snapshot.get(1..).unwrap_or_default()
                } else {
                    row.snapshot.as_slice()
                };
                for id in snapshot_ids {
                    push_unique_uuid(&mut added_ids, &mut seen_ids, id);
                }
                changelog.to_version = i64::from(row.version);
                changelog.to_timestamp = row.timestamp;
            }
            if to_versions.is_some() && changelog.to_version < upper_version {
                // The requested bound has no version row (history was
                // compacted away); the caller must rebuild instead of
                // applying a shorter window.
                changelog.to_version = upper_version;
                changelog.requires_rebuild = true;
            }

            if changelog.requires_rebuild || changelog.partition_deleted {
                changelogs.push(changelog);
                continue;
            }

            if let Some(baseline) = &baseline {
                let baseline_ids = baseline
                    .snapshot
                    .iter()
                    .map(|id| (id.high, id.low))
                    .collect::<HashSet<_>>();
                added_ids.retain(|id| !baseline_ids.contains(&(id.high, id.low)));
            }
            exclude_compaction_outputs(&mut added_ids, &compaction_ids);
            if !added_ids.is_empty() {
                pending.push((changelogs.len(), added_ids));
            }
            changelogs.push(changelog);
        }

        if !pending.is_empty() {
            let mut all_ids: Vec<entity::Uuid> = Vec::new();
            let mut seen_ids: HashSet<(u64, u64)> = HashSet::new();
            for (_, ids) in &pending {
                for id in ids {
                    push_unique_uuid(&mut all_ids, &mut seen_ids, id);
                }
            }
            let joined_commit_id = all_ids
                .iter()
                .map(|commit_id| {
                    format!("{:0>16x}{:0>16x}", commit_id.high, commit_id.low)
                })
                .collect::<Vec<String>>()
                .join("");
            let commits = self
                .execute_query(
                    DaoType::ListDataCommitInfoByTableIdAndCommitIds as i32,
                    [table_id, joined_commit_id.as_str()].join(PARAM_DELIM),
                )
                .await?
                .data_commit_info;
            for (index, ids) in pending {
                let wanted = ids
                    .iter()
                    .map(|id| (id.high, id.low))
                    .collect::<HashSet<_>>();
                let partition_desc = &changelogs[index].partition_desc;
                let commits = commits
                    .iter()
                    .filter(|commit| {
                        commit.partition_desc == *partition_desc
                            && commit.commit_id.is_some_and(|commit_id| {
                                wanted.contains(&(commit_id.high, commit_id.low))
                            })
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                changelogs[index].added_files = active_added_files(&commits);
            }
        }

        Ok(IncrementalWindow::from_partitions(changelogs))
    }

    pub async fn get_single_data_commit_info(
        &self,
        table_id: &str,
        partition_desc: &str,
        commit_id: &str,
    ) -> Result<Option<DataCommitInfo>> {
        match self
            .execute_query(
                DaoType::SelectOneDataCommitInfoByTableIdAndPartitionDescAndCommitId
                    as i32,
                [table_id, partition_desc, commit_id].join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(if wrapper.data_commit_info.is_empty() {
                None
            } else {
                Some(wrapper.data_commit_info[0].clone())
            }),
            Err(e) => Err(e),
        }
    }

    pub async fn get_partition_info_by_table_id_and_partition_list(
        &self,
        table_id: &str,
        partition_desc_list: &[String],
    ) -> Result<Vec<PartitionInfo>> {
        match self
            .execute_query(
                DaoType::ListPartitionDescByTableIdAndParList as i32,
                [
                    table_id,
                    partition_desc_list.join(PARTITION_DESC_DELIM).as_str(),
                ]
                .join(PARAM_DELIM),
            )
            .await
        {
            Ok(wrapper) => Ok(wrapper.partition_info),
            Err(e) => Err(e),
        }
    }

    pub fn get_client_secret(&self) -> &String {
        &self.secret
    }

    /// Replace a table's schema metadata, clearing the Arrow IPC mirror so
    /// every reader parses the new schema from `table_schema`.
    ///
    /// **Unchecked**: it overwrites whatever definition is stored, so a
    /// concurrent change to the table is lost. Kept for external callers;
    /// in-tree writers use [`Self::alter_table_definition`], which publishes
    /// only onto the definition the change was computed from.
    pub async fn update_table_schema(&self, table_id: &str, schema: &str) -> Result<()> {
        self.execute_update(
            DaoType::UpdateTableInfoById as i32,
            [table_id, "", "", schema].join(PARAM_DELIM),
        )
        .await?;
        Ok(())
    }

    /// Publish a new schema and/or properties for a table, but only if the
    /// table is still exactly the definition `expected` describes.
    ///
    /// One PostgreSQL transaction locks the `table_info` row `FOR UPDATE`,
    /// compares its identity (name, namespace, schema, partitions, properties,
    /// schema hash) with `expected` and applies `update`. Publications
    /// (`commit_update`, `commit_transaction`) share-lock the same row, so a
    /// write planned against the old definition either commits before this
    /// change or fails its own identity check after it. A second concurrent
    /// alteration waits for this one and then sees a changed row.
    ///
    /// A mismatch is [`LakeSoulMetaDataError::CommitConflict`]; a missing row
    /// is [`LakeSoulMetaDataError::NotFound`]. Nothing is written in either
    /// case.
    pub async fn alter_table_definition(
        &self,
        expected: &TableInfo,
        update: &TableDefinitionUpdate,
    ) -> Result<()> {
        let guard = self.client.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        // Dropping the transaction on an error rolls it back.
        apply_table_definition(&transaction, expected, update).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Transfer a table's logical owner.
    ///
    /// The update is conditional on the expected current creator, so a
    /// concurrent owner change is a [`LakeSoulMetaDataError::CommitConflict`]
    /// instead of silently overwriting the new owner. Only `table_info`
    /// carries the creator; name/path/partition rows are keyed by table id.
    pub async fn alter_table_owner(
        &self,
        table_id: &str,
        expected_creator: &str,
        new_creator: &str,
    ) -> Result<()> {
        let guard = self.client.lock().await.clone();
        let connection = guard.get(QueryType::RW).await?;
        let updated = connection
            .execute(
                "update table_info set creator = $3::TEXT \
                 where table_id = $1::TEXT and creator = $2::TEXT",
                &[&table_id, &expected_creator, &new_creator],
            )
            .await?;
        if updated == 0 {
            let exists: bool = connection
                .query_one(
                    "select exists(select 1 from table_info where table_id = $1::TEXT)",
                    &[&table_id],
                )
                .await?
                .get(0);
            if !exists {
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} no longer exists"
                )));
            }
            return Err(LakeSoulMetaDataError::CommitConflict(
                "the table owner changed concurrently; retry the statement".to_string(),
            ));
        }
        Ok(())
    }

    pub async fn update_table_properties(
        &self,
        table_id: &str,
        properties: &str,
    ) -> Result<i32> {
        // 获取现有表信息
        let table_info = self.get_table_info_by_table_id(table_id).await?;

        if let Some(table_info) = table_info {
            // 解析新的和原始的properties
            let new_properties: serde_json::Value = serde_json::from_str(properties)?;
            let mut new_properties = new_properties
                .as_object()
                .ok_or(LakeSoulMetaDataError::Internal(
                    "Invalid properties format".to_string(),
                ))?
                .clone();

            if let Ok(origin_properties) =
                serde_json::from_str::<serde_json::Value>(&table_info.properties)
                && let Some(origin_obj) = origin_properties.as_object()
            {
                // 如果原始properties中包含domain,保留它
                if let Some(domain) = origin_obj.get("domain") {
                    new_properties.insert("domain".to_string(), domain.clone());
                }
            }

            if serde_json::from_str::<serde_json::Value>(&table_info.properties)?
                == serde_json::Value::Object(new_properties.clone())
            {
                return Ok(0);
            }
            // 更新properties
            self.execute_update(
                DaoType::UpdateTableInfoPropertiesById as i32,
                [table_id, &serde_json::to_string(&new_properties)?].join(PARAM_DELIM),
            )
            .await
        } else {
            Err(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' not found",
                table_id
            )))
        }
    }

    /// Update table properties only if the stored value still equals
    /// `expected`.  Returns `false` when another writer changed the row in
    /// between, so callers can re-read and retry instead of overwriting
    /// unrelated properties.
    pub async fn update_table_properties_if_unchanged(
        &self,
        table_id: &str,
        expected: &str,
        properties: &str,
    ) -> Result<bool> {
        let guard = self.client.lock().await;
        let updated = guard
            .execute(
                "update table_info set properties = ($1::text)::json \
                 where table_id = $2 and properties::jsonb = ($3::text)::jsonb",
                QueryType::RW,
                &[&properties, &table_id, &expected],
            )
            .await?;
        Ok(updated > 0)
    }

    pub async fn update_table_short_name(
        &self,
        table_path: &str,
        table_id: &str,
        table_name: &str,
        table_namespace: &str,
    ) -> Result<()> {
        let table_info = self.get_table_info_by_table_id(table_id).await?;
        if let Some(table_info) = table_info {
            // 检查现有表名
            if !table_info.table_name.is_empty() {
                if table_info.table_name != table_name {
                    return Err(LakeSoulMetaDataError::Internal(format!(
                        "Table name already exists {} for table id {}",
                        table_info.table_name, table_id
                    )));
                }
                return Ok(());
            }

            // 更新表信息
            self.execute_update(
                DaoType::UpdateTableInfoById as i32,
                [table_id, table_name, table_path, ""].join(PARAM_DELIM),
            )
            .await?;

            // 插入新的表名ID映射
            self.insert_table_name_id(&TableNameId {
                table_name: table_name.to_string(),
                table_id: table_id.to_string(),
                table_namespace: table_namespace.to_string(),
                domain: table_info.domain,
            })
            .await?;
            Ok(())
        } else {
            Err(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' not found",
                table_id
            )))
        }
    }
}

/// Replay resolved commits into active file operations, mirroring the JVM
/// `filterFiles` behaviour: the operations are walked backwards so a `del`
/// suppresses an earlier `add` of the same path, then the commit order is
/// restored. Only `add` operations are projected by `map`.
fn replay_active_files<'a, T>(
    commits: &'a [DataCommitInfo],
    mut map: impl FnMut(&'a DataCommitInfo, &'a entity::DataFileOp) -> T,
) -> Vec<T> {
    let mut deleted_paths = HashSet::new();
    let mut active = Vec::new();
    for commit in commits.iter().rev() {
        for file_op in commit.file_ops.iter().rev() {
            match file_op.file_op() {
                entity::FileOp::Del => {
                    deleted_paths.insert(file_op.path.as_str());
                }
                entity::FileOp::Add if !deleted_paths.contains(file_op.path.as_str()) => {
                    active.push(map(commit, file_op));
                }
                entity::FileOp::Add => {}
            }
        }
    }
    active.reverse();
    active
}

fn active_data_files(commits: &[DataCommitInfo]) -> Vec<String> {
    replay_active_files(commits, |_, file_op| file_op.path.clone())
}

/// Turn resolved commits into added files, preserving each add's recorded
/// metadata.
fn active_added_files(commits: &[DataCommitInfo]) -> Vec<DataFileInfo> {
    replay_active_files(commits, |commit, file_op| DataFileInfo {
        partition_desc: commit.partition_desc.clone(),
        path: file_op.path.clone(),
        file_op: "add".to_string(),
        size: file_op.size,
        bucket_id: None,
        modification_time: commit.timestamp,
        file_exist_cols: file_op.file_exist_cols.clone(),
    })
}

/// Clamp a partition version into the `i32` range used by the metadata tables.
fn clamp_version(version: i64) -> i32 {
    version.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32
}

fn push_unique_uuid(
    ids: &mut Vec<entity::Uuid>,
    seen: &mut HashSet<(u64, u64)>,
    id: &entity::Uuid,
) {
    if seen.insert((id.high, id.low)) {
        ids.push(*id);
    }
}

/// Drop compaction outputs from a changelog id set.
///
/// `partition_info.snapshot` is the cumulative commit set at a version: an
/// append after a compaction lists the compaction output again, even though
/// that output only rewrites rows the cursor already consumed.  Filtering only
/// the compaction row itself is not enough, because the next append's snapshot
/// re-adds the output and the caller would read the whole table as new rows.
fn exclude_compaction_outputs(
    added_ids: &mut Vec<entity::Uuid>,
    compaction_ids: &HashSet<(u64, u64)>,
) {
    if compaction_ids.is_empty() {
        return;
    }
    added_ids.retain(|id| !compaction_ids.contains(&(id.high, id.low)));
}

/// Decide the partition row one compaction attempt should publish.
///
/// Returns `(version, snapshot)` when the mirrored read snapshot is still
/// publishable. `None` means the attempt must be dropped: the mirrored read is
/// ahead of the source, its version no longer carries the mirrored snapshot,
/// or an intervening update/compaction superseded this compaction. A delete in
/// the window is deliberately not a conflict; it leaves an empty head snapshot,
/// so the result is just the compaction commit (Spark parity).
async fn plan_compaction_snapshot(
    tx: &tokio_postgres::Transaction<'_>,
    read: &PartitionInfo,
    commit_id: uuid::Uuid,
) -> Result<Option<(i32, Vec<uuid::Uuid>)>> {
    let Some(head) = tx
        .query_opt(
            "select version, snapshot from partition_info
             where table_id=$1 and partition_desc=$2
             order by version desc limit 1 for share",
            &[&read.table_id, &read.partition_desc],
        )
        .await?
    else {
        return Ok(None);
    };
    let head_version: i32 = head.get(0);
    let head_snapshot: Vec<uuid::Uuid> = head.get(1);
    let expected: Vec<_> = read
        .snapshot
        .iter()
        .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low))
        .collect();
    if head_version < read.version
        || (head_version == read.version && head_snapshot != expected)
    {
        return Ok(None);
    }

    let mut snapshot = vec![commit_id];
    if head_version > read.version {
        // Verify the read lineage and completeness of the intervening history
        // before using it to rule out a conflicting replacement.
        let history = tx
            .query_one(
                "select count(*),
                        count(*) filter (where version=$3 and snapshot=$5::uuid[]),
                        count(*) filter (where version>$3 and commit_op in ('UpdateCommit','CompactionCommit'))
                 from partition_info where table_id=$1 and partition_desc=$2
                   and version between $3 and $4",
                &[
                    &read.table_id,
                    &read.partition_desc,
                    &read.version,
                    &head_version,
                    &expected,
                ],
            )
            .await?;
        let count = i64::from(head_version) - i64::from(read.version) + 1;
        if history.get::<_, i64>(0) != count
            || history.get::<_, i64>(1) != 1
            || history.get::<_, i64>(2) != 0
        {
            return Ok(None);
        }
        let read_ids: HashSet<_> = expected.iter().copied().collect();
        snapshot.extend(
            head_snapshot
                .into_iter()
                .filter(|id| !read_ids.contains(id)),
        );
    }

    let version = head_version.checked_add(1).ok_or_else(|| {
        LakeSoulMetaDataError::Internal("compaction version overflow".into())
    })?;
    Ok(Some((version, snapshot)))
}

/// Write the compaction data commit and its partition row. The returned row
/// count is zero when a concurrent writer already claimed this version; the
/// caller must roll back and retry.
async fn insert_compaction_publication(
    tx: &tokio_postgres::Transaction<'_>,
    table: &TableInfo,
    read: &PartitionInfo,
    version: i32,
    commit_id: uuid::Uuid,
    ops: &[DataFileOp],
    snapshot: &[uuid::Uuid],
) -> Result<u64> {
    tx.execute(
        "insert into data_commit_info
             (table_id, partition_desc, commit_id, file_ops, commit_op, committed, domain, timestamp)
         values ($1, $2, $3, $4, 'CompactionCommit', true, $5,
                 (extract(epoch from clock_timestamp()) * 1000)::bigint)",
        &[
            &table.table_id,
            &read.partition_desc,
            &commit_id,
            &ops,
            &table.domain,
        ],
    )
    .await?;
    let inserted = tx
        .execute(
            "insert into partition_info
                 (table_id, partition_desc, version, snapshot, commit_op, expression, domain)
             values ($1, $2, $3, $4::uuid[], 'CompactionCommit', $5, $6)
             on conflict (table_id, partition_desc, version) do nothing",
            &[
                &table.table_id,
                &read.partition_desc,
                &version,
                &snapshot,
                &read.expression,
                &table.domain,
            ],
        )
        .await?;
    Ok(inserted)
}

/// Record the input files this compaction replaced. Only called after the
/// partition row was inserted, so a skipped publication never creates cleanup
/// candidates.
async fn insert_compaction_discards(
    tx: &tokio_postgres::Transaction<'_>,
    table_path: &str,
    partition: &str,
    paths: &[&str],
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    // Start the cleaner's retention window when PG registers the discard.
    // Existing registrations may already have a Flink timer or queued delete.
    // Pinned commits may spell the same path with a different file:/s3a:
    // scheme; normalize both sides before excluding it from the queue.
    tx.execute(
        "insert into discard_compressed_file_info
             (file_path, table_path, partition_desc, timestamp, t_date)
         select distinct path, $1::text, $2::text,
                floor(extract(epoch from statement_timestamp()) * 1000)::bigint,
                statement_timestamp()::date
         from unnest($3::text[]) as d(path)
         where not exists (
             select 1 from data_commit_info c
             cross join lateral unnest(c.file_ops) as f
             where c.pinned and
                 regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') =
                 regexp_replace(regexp_replace(d.path,'^file:/+','/'),'^s3a://','s3://')
         )
         on conflict (file_path) do nothing",
        &[&table_path, &partition, &paths],
    )
    .await?;
    Ok(())
}

/// Merge the snapshot submitted by a stale commit with the commits that landed
/// concurrently: `submitted ++ (current − read)`, mirroring the JVM
/// `updateSubmitPartitionSnapshot`.
fn merge_submitted_snapshot(
    current: &mut PartitionInfo,
    submitted: &PartitionInfo,
    read: Option<&PartitionInfo>,
) {
    let mut snapshot = submitted.snapshot.clone();
    let read_ids = read
        .map(|info| {
            info.snapshot
                .iter()
                .map(|id| (id.high, id.low))
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    let mut concurrent = std::mem::take(&mut current.snapshot);
    concurrent.retain(|id| !read_ids.contains(&(id.high, id.low)));
    snapshot.extend(concurrent);
    current.snapshot = snapshot;
}

fn data_commit_info_list_from_files(
    table_info: &TableInfo,
    files: Vec<DataFileInfo>,
    commit_op: CommitOp,
    timestamp: i64,
    domain: &str,
) -> Vec<DataCommitInfo> {
    let mut partition_files: HashMap<String, Vec<DataFileInfo>> = HashMap::new();
    for file in files {
        partition_files
            .entry(file.partition_desc.clone())
            .or_default()
            .push(file);
    }

    partition_files
        .into_iter()
        .map(|(partition_desc, files)| {
            let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
            DataCommitInfo {
                table_id: table_info.table_id.clone(),
                partition_desc,
                commit_id: Some(entity::Uuid { high, low }),
                pinned: false,
                file_ops: files
                    .into_iter()
                    .map(|file| entity::DataFileOp {
                        path: file.path,
                        file_op: entity::FileOp::Add.into(),
                        size: file.size,
                        file_exist_cols: file.file_exist_cols,
                    })
                    .collect(),
                commit_op: commit_op.into(),
                timestamp,
                committed: false,
                domain: domain.to_string(),
            }
        })
        .collect()
}

pub(crate) fn commit_error(error: tokio_postgres::Error) -> LakeSoulMetaDataError {
    // Constraint/transaction-rollback errors prove the commit aborted.
    // Other server errors can arrive after local durability.
    if error.code().is_some_and(|code| {
        matches!(&code.code()[..2], "23" | "40") && code.code() != "40003"
    }) {
        LakeSoulMetaDataError::PostgresError(error)
    } else {
        LakeSoulMetaDataError::InsertCommitOutcomeUnknown(error)
    }
}

pub(crate) async fn lock_table_identity<C: tokio_postgres::GenericClient + Sync>(
    transaction: &C,
    expected: &TableInfo,
) -> Result<()> {
    let row = transaction
        .query_opt(
            "select domain, table_name, table_namespace, table_schema, \
         partitions, properties, table_schema_arrow_ipc_json_hash \
         from table_info where table_id = $1::TEXT for share",
            &[&expected.table_id],
        )
        .await?
        .ok_or_else(|| {
            LakeSoulMetaDataError::NotFound(format!(
                "table {} no longer exists",
                expected.table_id
            ))
        })?;
    if TableIdentity::from_row(&row) != TableIdentity::from_table_info(expected)
        || row.get::<_, String>(0) != expected.domain
    {
        return Err(LakeSoulMetaDataError::CommitConflict(format!(
            "table {} changed before its transaction lock was acquired",
            expected.table_id,
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn later_append_snapshot_does_not_readd_compaction_output() {
        let compaction_output = entity::Uuid { high: 2, low: 2 };
        let appended = entity::Uuid { high: 3, low: 3 };
        // The changelog accumulates the cumulative append snapshot after the
        // baseline subtraction: [compaction output, appended commit].
        let mut added_ids = vec![compaction_output, appended];
        let compaction_ids =
            HashSet::from([(compaction_output.high, compaction_output.low)]);

        exclude_compaction_outputs(&mut added_ids, &compaction_ids);

        assert_eq!(added_ids, vec![appended]);
    }

    #[test]
    fn table_log_summary_omits_credentials_in_properties() {
        let table_info = TableInfo {
            table_id: "table-id".to_string(),
            table_namespace: "default".to_string(),
            table_name: "events".to_string(),
            table_path: "s3://bucket/events".to_string(),
            table_schema: "[]".to_string(),
            properties: r#"{"fs.s3a.access.key":"access-key-sentinel","fs.s3a.secret.key":"secret-key-sentinel"}"#.to_string(),
            partitions: ";".to_string(),
            domain: "public".to_string(),
            ..Default::default()
        };

        let summary = table_log_summary(&table_info);

        assert!(!summary.contains("access-key-sentinel"));
        assert!(!summary.contains("secret-key-sentinel"));
        assert!(!summary.contains("properties"));
    }

    #[test]
    fn table_log_summary_escapes_control_characters_in_retained_fields() {
        let table_info = TableInfo {
            table_id: "id\nforged".to_string(),
            table_namespace: "namespace\rforged".to_string(),
            table_name: "events\t\u{0}\u{1b}".to_string(),
            table_path: "s3://bucket/\npath\u{7f}".to_string(),
            ..Default::default()
        };

        let summary = table_log_summary(&table_info);

        assert!(!summary.chars().any(char::is_control));
        assert!(summary.contains(r#"table_id="id\nforged""#));
        assert!(summary.contains(r#"table_namespace="namespace\rforged""#));
        assert!(summary.contains(r#"table_name="events\t\0\u{1b}""#));
        assert!(summary.contains(r#"table_path="s3://bucket/\npath\u{7f}""#));
    }

    #[test]
    fn missing_secondary_url_in_properties_does_not_use_primary_default() {
        let config = "lakesoul.pg.url=jdbc:postgresql://primary.example:5432/production\n\
                      lakesoul.pg.username=production_user\n\
                      lakesoul.pg.password=secret\n";

        let error = pg_config_from_properties(
            config,
            SECONDARY_URL_PROP_KEY,
            SECONDARY_URL_ENV_KEY,
        )
        .unwrap_err();

        assert!(matches!(error, LakeSoulMetaDataError::NotFound(_)));
        assert!(!error.to_string().contains("127.0.0.1"));
        assert!(!error.to_string().contains("lakesoul_test"));
    }

    #[test]
    fn configured_secondary_url_is_used() {
        let config = "lakesoul.pg.secondary.url=jdbc:postgresql://secondary.example:5433/production\n\
             lakesoul.pg.username=production_user\n\
             lakesoul.pg.password=secret\n";

        let secondary = pg_config_from_properties(
            config,
            SECONDARY_URL_PROP_KEY,
            SECONDARY_URL_ENV_KEY,
        )
        .unwrap();

        assert_eq!(
            secondary,
            "host=secondary.example port=5433 dbname=production \
             user=production_user password=secret"
        );
    }

    /// The secret is the one every LakeSoul engine derives: md5 of
    /// `!@<user>#$<password>&*`, from the settings alone.
    #[test]
    fn client_secret_is_derived_from_the_config_alone() {
        // Port 1 on a reserved host: nothing could answer a connection.
        let config = "host=offline.invalid port=1 dbname=lakesoul user=alice \
                      password=s3cret";
        assert_eq!(
            client_secret_from_config(config).unwrap(),
            "ad34237556096bf9c6886bd845e00504"
        );
        let properties = "lakesoul.pg.url=jdbc:postgresql://offline.invalid:1/lakesoul\n\
                          lakesoul.pg.username=alice\n\
                          lakesoul.pg.password=s3cret\n";
        let from_properties = pg_config_from_properties(
            properties,
            PRIMARY_URL_PROP_KEY,
            PRIMARY_URL_ENV_KEY,
        )
        .unwrap();
        assert_eq!(
            client_secret_from_config(&from_properties).unwrap(),
            "ad34237556096bf9c6886bd845e00504"
        );
        assert!(matches!(
            client_secret_from_config("host=h port=1 dbname=d user=alice"),
            Err(LakeSoulMetaDataError::NotFound(_))
        ));
    }

    #[test]
    fn data_files_are_grouped_into_partition_commits() {
        let table_info = TableInfo {
            table_id: "table-id".to_string(),
            ..Default::default()
        };
        let files = vec![
            DataFileInfo {
                partition_desc: "part=a".to_string(),
                path: "file-a-1.parquet".to_string(),
                size: 10,
                file_exist_cols: "id,value".to_string(),
                ..Default::default()
            },
            DataFileInfo {
                partition_desc: "part=a".to_string(),
                path: "file-a-2.parquet".to_string(),
                size: 20,
                file_exist_cols: "id,value".to_string(),
                ..Default::default()
            },
            DataFileInfo {
                partition_desc: "part=b".to_string(),
                path: "file-b.parquet".to_string(),
                size: 30,
                file_exist_cols: "id,value".to_string(),
                ..Default::default()
            },
        ];

        let mut commits = data_commit_info_list_from_files(
            &table_info,
            files,
            CommitOp::MergeCommit,
            123,
            "public",
        );
        commits.sort_by(|left, right| left.partition_desc.cmp(&right.partition_desc));

        assert_eq!(commits.len(), 2);
        assert_eq!(commits[0].partition_desc, "part=a");
        assert_eq!(commits[0].file_ops.len(), 2);
        assert_eq!(commits[1].partition_desc, "part=b");
        assert_eq!(commits[1].file_ops[0].size, 30);
        assert_eq!(commits[0].commit_op(), CommitOp::MergeCommit);
        assert_eq!(commits[0].timestamp, 123);
        assert_eq!(commits[0].domain, "public");
        assert!(commits.iter().all(|commit| commit.commit_id.is_some()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_transaction_drops_before_creating_a_replacement() {
        let client = MetaDataClient::from_env().await.unwrap();
        let suffix = uuid::Uuid::new_v4();
        let table_name = format!("tx_replace_{suffix}");
        let old = TableInfo {
            table_id: format!("table_{suffix}_old"),
            table_namespace: "default".to_string(),
            table_name: table_name.clone(),
            table_path: format!("file:///tmp/{table_name}_old"),
            properties: "{}".to_string(),
            domain: "public".to_string(),
            ..Default::default()
        };
        client.create_table(old.clone()).await.unwrap();
        let replacement = TableInfo {
            table_id: format!("table_{suffix}_new"),
            table_path: format!("file:///tmp/{table_name}_new"),
            ..old.clone()
        };
        client
            .commit_metadata_transaction(MetadataChangeSet {
                creates: vec![replacement.clone()],
                drops: vec![old],
                ..Default::default()
            })
            .await
            .unwrap();
        let stored = client
            .get_table_info_by_table_name(&table_name, "default")
            .await
            .unwrap()
            .expect("the replacement table exists");
        assert_eq!(stored.table_id, replacement.table_id);
        assert_eq!(
            client
                .get_table_path_id_by_table_path(&replacement.table_path)
                .await
                .unwrap()
                .expect("the replacement path exists")
                .table_id,
            replacement.table_id
        );
        client
            .delete_table_by_table_info_cascade(&stored)
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_create_table_if_not_exists_has_one_winner() {
        // Separate clients exercise PostgreSQL arbitration rather than the
        // per-client mutex.
        let first_client = MetaDataClient::from_env().await.unwrap();
        let second_client = MetaDataClient::from_env().await.unwrap();
        let suffix = uuid::Uuid::new_v4();
        let table_name = format!("concurrent_create_{suffix}");
        let creator = std::env::var("LAKESOUL_PG_USERNAME")
            .unwrap_or_else(|_| "lakesoul_test".into());
        let first = TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_namespace: "default".to_string(),
            table_name: table_name.clone(),
            table_path: format!("file:///tmp/{table_name}_first"),
            properties: "{}".to_string(),
            domain: "public".to_string(),
            creator: creator.clone(),
            ..Default::default()
        };
        let second = TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_path: format!("file:///tmp/{table_name}_second"),
            ..first.clone()
        };

        let (first_result, second_result) = tokio::join!(
            first_client.create_table_if_not_exists(first.clone()),
            second_client.create_table_if_not_exists(second.clone()),
        );
        let outcomes = [first_result.unwrap(), second_result.unwrap()];
        assert_eq!(outcomes.into_iter().filter(|created| *created).count(), 1);

        let stored = first_client
            .get_table_info_by_table_name(&table_name, "default")
            .await
            .unwrap()
            .expect("the winning table must be complete");
        let winner = if stored.table_id == first.table_id {
            &first
        } else {
            assert_eq!(stored.table_id, second.table_id);
            &second
        };
        let loser = if winner.table_id == first.table_id {
            &second
        } else {
            &first
        };
        assert_eq!(stored, *winner);
        assert_eq!(
            first_client
                .get_table_path_id_by_table_path(&winner.table_path)
                .await
                .unwrap()
                .unwrap()
                .table_id,
            winner.table_id
        );
        assert!(
            first_client
                .get_table_path_id_by_table_path(&loser.table_path)
                .await
                .unwrap()
                .is_none(),
            "the losing statement must not leave partial metadata"
        );

        first_client
            .delete_table_by_table_info_cascade(&stored)
            .await
            .unwrap();
    }

    #[test]
    fn snapshot_replay_keeps_adds_not_deleted_in_version_order() {
        let file_op = |path: &str, operation: entity::FileOp| entity::DataFileOp {
            path: path.to_string(),
            file_op: operation.into(),
            ..Default::default()
        };
        let commits = vec![
            DataCommitInfo {
                file_ops: vec![
                    file_op("replaced.parquet", entity::FileOp::Add),
                    file_op("readded.parquet", entity::FileOp::Add),
                    file_op("active.parquet", entity::FileOp::Add),
                ],
                ..Default::default()
            },
            DataCommitInfo {
                file_ops: vec![
                    file_op("replaced.parquet", entity::FileOp::Del),
                    file_op("readded.parquet", entity::FileOp::Del),
                ],
                ..Default::default()
            },
            DataCommitInfo {
                file_ops: vec![
                    file_op("readded.parquet", entity::FileOp::Add),
                    file_op("new.parquet", entity::FileOp::Add),
                ],
                ..Default::default()
            },
        ];

        let paths = active_added_files(&commits)
            .into_iter()
            .map(|file| file.path)
            .collect::<Vec<_>>();
        assert_eq!(
            paths,
            vec!["active.parquet", "readded.parquet", "new.parquet"]
        );
        assert_eq!(active_data_files(&commits), paths);
    }

    #[test]
    fn snapshot_replay_preserves_per_file_size_and_column_metadata() {
        let file_op =
            |path: &str, operation: entity::FileOp, size: i64, columns: &str| {
                entity::DataFileOp {
                    path: path.to_string(),
                    file_op: operation.into(),
                    size,
                    file_exist_cols: columns.to_string(),
                }
            };
        let commit = |timestamp: i64, file_ops: Vec<entity::DataFileOp>| DataCommitInfo {
            table_id: "table-id".to_string(),
            partition_desc: "part=a".to_string(),
            timestamp,
            file_ops,
            ..Default::default()
        };
        let commits = vec![
            commit(
                100,
                vec![
                    file_op("replaced.parquet", entity::FileOp::Add, 10, "id"),
                    file_op("kept.parquet", entity::FileOp::Add, 20, "id,value"),
                    file_op("rewritten.parquet", entity::FileOp::Add, 30, "id,value"),
                ],
            ),
            commit(
                200,
                vec![
                    file_op("replaced.parquet", entity::FileOp::Del, 0, ""),
                    file_op("rewritten.parquet", entity::FileOp::Del, 0, ""),
                ],
            ),
            commit(
                300,
                vec![
                    file_op("rewritten.parquet", entity::FileOp::Add, 31, "id,flag"),
                    file_op("appended.parquet", entity::FileOp::Add, 40, "id"),
                ],
            ),
        ];

        let files = active_added_files(&commits);
        assert_eq!(
            files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            vec!["kept.parquet", "rewritten.parquet", "appended.parquet"]
        );
        assert_eq!(
            files.iter().map(|file| file.size).collect::<Vec<_>>(),
            vec![20, 31, 40]
        );
        assert_eq!(
            files
                .iter()
                .map(|file| file.file_exist_cols.as_str())
                .collect::<Vec<_>>(),
            vec!["id,value", "id,flag", "id"]
        );
        assert_eq!(
            files
                .iter()
                .map(|file| file.modification_time)
                .collect::<Vec<_>>(),
            vec![100, 300, 300]
        );
        assert!(files.iter().all(|file| file.partition_desc == "part=a"));
        assert!(files.iter().all(|file| file.file_op == "add"));
        assert!(files.iter().all(|file| file.bucket_id.is_none()));
    }

    #[test]
    fn snapshot_replay_applies_operation_order_within_a_commit() {
        let file_op =
            |path: &str, operation: entity::FileOp, size: i64| entity::DataFileOp {
                path: path.to_string(),
                file_op: operation.into(),
                size,
                file_exist_cols: "id".to_string(),
            };
        let commit = |timestamp: i64, file_ops: Vec<entity::DataFileOp>| DataCommitInfo {
            partition_desc: "part=a".to_string(),
            timestamp,
            file_ops,
            ..Default::default()
        };
        let commits = vec![
            // The delete follows the add in the same commit, so it removes it.
            commit(
                10,
                vec![
                    file_op("dropped.parquet", entity::FileOp::Add, 1),
                    file_op("dropped.parquet", entity::FileOp::Del, 0),
                ],
            ),
            // A later add of an earlier-deleted path is a fresh live version.
            commit(
                20,
                vec![
                    file_op("kept.parquet", entity::FileOp::Del, 0),
                    file_op("kept.parquet", entity::FileOp::Add, 5),
                ],
            ),
        ];

        let files = active_added_files(&commits);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "kept.parquet");
        assert_eq!(files[0].size, 5);
        assert_eq!(files[0].modification_time, 20);
    }

    #[test]
    fn snapshot_replay_of_no_commits_is_empty() {
        assert!(active_added_files(&[]).is_empty());
    }

    #[test]
    fn added_files_drop_earlier_adds_of_deleted_paths() {
        let file_op = |path: &str, operation: entity::FileOp| entity::DataFileOp {
            path: path.to_string(),
            file_op: operation.into(),
            size: 7,
            file_exist_cols: "id".to_string(),
        };
        let commit = |file_ops: Vec<entity::DataFileOp>| DataCommitInfo {
            partition_desc: "part=a".to_string(),
            timestamp: 42,
            file_ops,
            ..Default::default()
        };
        let commits = vec![
            commit(vec![
                file_op("replaced.parquet", entity::FileOp::Add),
                file_op("readded.parquet", entity::FileOp::Add),
                file_op("kept.parquet", entity::FileOp::Add),
            ]),
            commit(vec![
                file_op("replaced.parquet", entity::FileOp::Del),
                file_op("readded.parquet", entity::FileOp::Del),
                file_op("readded.parquet", entity::FileOp::Add),
            ]),
        ];

        let files = active_added_files(&commits);
        let paths = files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>();
        // `replaced.parquet` is deleted after it was added; `readded.parquet` is
        // added again after its delete and must survive.
        assert_eq!(paths, vec!["kept.parquet", "readded.parquet"]);
        assert!(files.iter().all(|file| file.file_op == "add"));
        assert!(files.iter().all(|file| file.partition_desc == "part=a"));
        assert!(files.iter().all(|file| file.modification_time == 42));
        assert!(files.iter().all(|file| file.size == 7));
    }

    #[test]
    fn clamp_version_saturates_at_i32_bounds() {
        assert_eq!(clamp_version(-1), -1);
        assert_eq!(clamp_version(i64::from(i32::MAX) + 10), i32::MAX);
        assert_eq!(clamp_version(i64::from(i32::MIN) - 10), i32::MIN);
    }
}
