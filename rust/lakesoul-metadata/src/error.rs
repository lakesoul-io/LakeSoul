// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The error type for the LakeSoul metadata.

use bb8_postgres::bb8::RunError;
use std::{error::Error, io, num, result, sync::Arc};
use thiserror::Error;

/// Result type for operations that could result in an [LakeSoulMetaDataError]
pub type Result<T, E = LakeSoulMetaDataError> = result::Result<T, E>;

/// Result type for operations that could result in an [LakeSoulMetaDataError] and needs to be shared (wrapped into `Arc`).
pub type SharedResult<T> = result::Result<T, Arc<LakeSoulMetaDataError>>;

/// Error type for generic operations that could result in LakeSoulMetaDataError::External
pub type GenericError = Box<dyn std::error::Error + Send + Sync>;

fn fmt_pg_error(err: &tokio_postgres::Error) -> String {
    let mut ret = err.to_string();
    if let Some(err) = err.source() {
        ret.push_str(&format!(": {}", err));
    }
    ret
}

/// DataFusion error
#[derive(Error, Debug)]
pub enum LakeSoulMetaDataError {
    #[error("postgres error: {}",fmt_pg_error(.0))]
    PostgresError(#[from] tokio_postgres::Error),
    #[error("postgres pool error: {0}")]
    PostgresPoolError(#[from] RunError<tokio_postgres::Error>),
    #[error(
        "INSERT snapshot conflict on table {table_id} partition {partition_desc}: expected version {expected_version}, found {actual_version}; retry the statement"
    )]
    InsertConflict {
        table_id: String,
        partition_desc: String,
        expected_version: i32,
        actual_version: i32,
    },
    #[error(
        "INSERT commit outcome is unknown; retain its files and inspect metadata before retrying: {0}"
    )]
    InsertCommitOutcomeUnknown(#[source] tokio_postgres::Error),
    #[error("IO error: {0}")]
    IoError(#[from] io::Error),
    #[error("serde_json error: {0}")]
    SerdeJsonError(#[from] serde_json::Error),
    #[error("parse_int error: {0}")]
    ParseIntError(#[from] num::ParseIntError),
    #[error("parse_url error: {0}")]
    ParseUrlError(#[from] url::ParseError),
    #[error("uuid error: {0}")]
    UuidError(#[from] uuid::Error),
    #[error("prost decode error: {0}")]
    ProstDecodeError(#[from] prost::DecodeError),
    #[error("prost encode error: {0}")]
    ProstEncodeError(#[from] prost::EncodeError),
    #[error(
        "Internal error: {0}\nThis was likely caused by a bug in LakeSoul's \
    code, and we would welcome that you file an bug report in our issue tracker"
    )]
    Internal(String),
    #[error("Not found error: {0}")]
    NotFound(String),
    #[error("Already exists: {0}")]
    AlreadyExists(String),
    #[error("Dependent objects still exist: {0}")]
    DependentObjects(String),
    #[error("Permission denied: {0}")]
    PermissionDenied(String),
    #[error("Metadata commit conflict: {0}")]
    CommitConflict(String),
    #[error("text maintenance publication claim expired or was replaced")]
    TextMaintenanceClaimLost,
    #[error(
        "index commit conflict: expected generation {expected_generation} version \
         {expected_version}, found generation {actual_generation} version \
         {actual_version}"
    )]
    IndexVersionConflict {
        expected_generation: u64,
        expected_version: u64,
        actual_generation: u64,
        actual_version: u64,
    },
    #[error(
        "{kind} index shard '{index_prefix}' is marked as dropped; refusing to \
         recreate it"
    )]
    IndexDropped { kind: String, index_prefix: String },
    #[error("Other error: {0}")]
    Other(#[from] GenericError),
}

impl From<io::ErrorKind> for LakeSoulMetaDataError {
    fn from(kind: io::ErrorKind) -> Self {
        Self::from(io::Error::from(kind))
    }
}
