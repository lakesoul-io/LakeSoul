// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Per-statement write semantics shared by a SQL front end and the sink.
//!
//! The mode lives in the session config as an extension, so a front end can
//! select the conflict behaviour of the statement it is about to execute
//! without changing the table or the plan. Writers that do not know about the
//! extension get [`ConflictMode::Reject`], which is the historical behaviour:
//! a plain `INSERT` into a primary-key table fails on duplicate keys.

use std::fmt;
use std::sync::Arc;

/// Re-exported so SQL front ends that depend on this crate can map a NOT NULL
/// violation without depending on the writer crate directly.
pub use lakesoul_io::writer::async_writer::NotNullViolation;
use std::sync::atomic::{AtomicU8, Ordering};

/// Opt in to single-transaction publication for SQL autocommit appends.
/// The coordinator reads this from its task context, not from a worker.
#[derive(Debug)]
pub struct AtomicAppendPublication;

/// What an insert does when a row's key is already present.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConflictMode {
    /// Reject the statement (SQL `INSERT`, LakeSoul "insert-only").
    #[default]
    Reject,
    /// Drop the conflicting row (`ON CONFLICT DO NOTHING`).
    Skip,
}

impl ConflictMode {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Skip,
            _ => Self::Reject,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            Self::Reject => 0,
            Self::Skip => 1,
        }
    }
}

/// Handle to the conflict mode of the statement currently being executed.
///
/// Cloning shares the value. A session installs one handle in its config; the
/// front end sets it before planning a statement and the sink reads it while
/// planning the write.
#[derive(Debug, Clone, Default)]
pub struct LakeSoulWriteMode {
    mode: Arc<AtomicU8>,
}

impl LakeSoulWriteMode {
    pub fn new() -> Self {
        Self::default()
    }

    /// The mode installed in `session`, or the default when the session has no
    /// handle (every non-SQL front end).
    pub fn from_session(session: &dyn datafusion::catalog::Session) -> ConflictMode {
        session
            .config()
            .get_extension::<Self>()
            .map(|mode| mode.get())
            .unwrap_or_default()
    }

    pub fn get(&self) -> ConflictMode {
        ConflictMode::from_u8(self.mode.load(Ordering::Acquire))
    }

    pub fn set(&self, mode: ConflictMode) {
        self.mode.store(mode.as_u8(), Ordering::Release);
    }
}

impl fmt::Display for LakeSoulWriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.get())
    }
}

/// A write violation that a SQL front end maps to its own error class.
///
/// The writer already knows why the statement must fail; carrying the reason
/// as a typed error lets the PostgreSQL front end answer with the SQLSTATE a
/// client expects (`23505` for a unique violation) instead of a generic
/// internal error. The message stays user-facing and unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteViolation {
    /// Two rows of the same statement use the same key.
    DuplicateKey { table: String },
    /// A row's key is already committed in the table.
    ExistingKey { table: String },
    /// A NOT NULL column received NULL.
    NotNull { column: String },
    /// The upsert source would affect a row this command already modified.
    DuplicateUpsertRow { table: String },
    /// A transaction block would exceed the server's staged-file/byte limit.
    StagedLimit { what: String, limit: u64 },
    /// A value failed to convert while the statement was running.
    InvalidText { message: String },
    /// An arithmetic expression divided by zero while executing.
    DivisionByZero { message: String },
    /// A numeric value did not fit its target type while executing.
    NumericOutOfRange { message: String },
    /// A character value exceeded its column or array element limit.
    StringDataRightTruncation { message: String },
}

impl WriteViolation {
    /// PostgreSQL SQLSTATE for this violation.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::DuplicateKey { .. } | Self::ExistingKey { .. } => "23505",
            Self::NotNull { .. } => "23502",
            Self::DuplicateUpsertRow { .. } => "21000",
            Self::StagedLimit { .. } => "54000",
            Self::InvalidText { .. } => "22P02",
            Self::DivisionByZero { .. } => "22012",
            Self::NumericOutOfRange { .. } => "22003",
            Self::StringDataRightTruncation { .. } => {
                crate::pg_assignment::STRING_DATA_RIGHT_TRUNCATION
            }
        }
    }

    /// The violation a runtime Arrow failure stands for, when a PostgreSQL
    /// client tells it apart: a numeric value outside its target type
    /// (`22003`), a value that does not convert (`22P02`), or a division by
    /// zero (`22012`). Arrow reports a narrowing overflow as a `CastError`
    /// too, so the cast kernel's message separates the two cast failures.
    pub fn from_runtime_arrow(error: &arrow::error::ArrowError) -> Option<Self> {
        use arrow::error::ArrowError;
        let message = error.to_string();
        match error {
            ArrowError::CastError(detail) if overflowing_cast(detail) => {
                Some(Self::NumericOutOfRange { message })
            }
            ArrowError::ArithmeticOverflow(_) => {
                Some(Self::NumericOutOfRange { message })
            }
            ArrowError::InvalidArgumentError(detail)
                if decimal_precision_overflow(detail) =>
            {
                Some(Self::NumericOutOfRange { message })
            }
            ArrowError::CastError(_) | ArrowError::ParseError(_) => {
                Some(Self::InvalidText { message })
            }
            ArrowError::DivideByZero => Some(Self::DivisionByZero { message }),
            _ => None,
        }
    }
}

/// Whether an Arrow validation error says a decimal does not fit its
/// precision (PostgreSQL's `numeric field overflow`).
fn decimal_precision_overflow(detail: &str) -> bool {
    (detail.contains(" is too large to store in a Decimal")
        || detail.contains(" is too small to store in a Decimal"))
        && detail.contains(" of precision ")
}

/// Whether an `arrow-cast` error describes a value that does not fit its
/// target type (rather than one that does not convert at all): an integer or
/// float narrowed out of range, or a decimal that overflows a rescale or an
/// integer type. (A decimal that exceeds its precision is an
/// `InvalidArgumentError`, see [`decimal_precision_overflow`].)
fn overflowing_cast(detail: &str) -> bool {
    detail.starts_with("Can't cast value ")
        || detail.contains(". Overflowing on ")
        || detail.contains("Value overflows for output scale")
        || (detail.starts_with("value of ") && detail.contains(" is out of range "))
}

impl fmt::Display for WriteViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateKey { table } => write!(
                f,
                "INSERT contains a duplicate primary key in table '{table}'; \
                 use INSERT OR REPLACE for Upsert"
            ),
            Self::ExistingKey { table } => write!(
                f,
                "INSERT conflicts with an existing primary key in table '{table}'; \
                 use INSERT OR REPLACE for Upsert"
            ),
            Self::NotNull { column } => {
                write!(
                    f,
                    "null value in column \"{column}\" violates not-null constraint"
                )
            }
            Self::DuplicateUpsertRow { table } => write!(
                f,
                "ON CONFLICT DO UPDATE command cannot affect row a second time \
                 (table '{table}')"
            ),
            Self::StagedLimit { what, limit } => write!(
                f,
                "transaction block would exceed the server limit of {limit} \
                 staged {what}; COMMIT or ROLLBACK first"
            ),
            Self::InvalidText { message } => f.write_str(message),
            Self::DivisionByZero { message } => f.write_str(message),
            Self::NumericOutOfRange { message } => f.write_str(message),
            Self::StringDataRightTruncation { message } => f.write_str(message),
        }
    }
}

impl std::error::Error for WriteViolation {}

/// Marker prefix carried through transports that flatten errors to text.
pub const VIOLATION_MARKER: &str = "LakeSoul statement violation ";

/// A [`WriteViolation`] whose `Display` carries its SQLSTATE.
///
/// A distributed stage boundary re-encodes an error as text, so a typed
/// downcast no longer reaches the coordinator. The marker keeps the SQLSTATE
/// recoverable without matching user-facing prose. The wrapped violation stays
/// available as the error source for in-process callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedViolation {
    pub violation: WriteViolation,
}

impl EncodedViolation {
    pub fn new(violation: WriteViolation) -> Self {
        Self { violation }
    }

    /// Recover the SQLSTATE from a flattened marker message.
    pub fn sqlstate_of(message: &str) -> Option<&'static str> {
        let rest = message.split(VIOLATION_MARKER).nth(1)?;
        match rest.get(..5)? {
            "21000" => Some("21000"),
            "23502" => Some("23502"),
            "22P02" => Some("22P02"),
            "22012" => Some("22012"),
            "22003" => Some("22003"),
            "22001" => Some("22001"),
            _ => None,
        }
    }
}

impl fmt::Display for EncodedViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{VIOLATION_MARKER}{}: {}",
            self.violation.sqlstate(),
            self.violation
        )
    }
}

impl std::error::Error for EncodedViolation {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.violation)
    }
}

/// A write that lost a race with a concurrent writer.
///
/// LakeSoul validates a primary-key scan against a partition snapshot and then
/// publishes with a version comparison; if another writer moved the partition
/// in between, the statement is rolled back and must be retried. PostgreSQL's
/// closest class is `40001` (serialization failure), which clients already
/// treat as retryable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteConflict {
    /// Human-readable detail: table and partition that moved.
    pub detail: String,
}

impl WriteConflict {
    pub fn sqlstate(&self) -> &'static str {
        "40001"
    }
}

impl fmt::Display for WriteConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "could not serialize access due to a concurrent write: {}; retry the statement",
            self.detail
        )
    }
}

impl std::error::Error for WriteConflict {}

/// Why a SQL `UPDATE` cannot run against a table.
///
/// A read-modify-write statement needs one live row per primary key and
/// overwrite-style merge semantics; these table kinds express changes another
/// way, so the front end refuses the statement instead of bypassing the table's
/// write contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateUnsupported {
    /// No primary key: a row has no identity inside a partition.
    NoPrimaryKey,
    /// CDC table without a usable change column or primary key for the
    /// tombstone + new-row write. Eligible CDC tables support UPDATE.
    Cdc,
    /// `appendOnly` table: updates would violate its write contract.
    AppendOnly,
    /// A non-overwrite merge operator changes what an updated row means.
    CustomMergeOperator,
}

impl fmt::Display for UpdateUnsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoPrimaryKey => {
                write!(
                    f,
                    "UPDATE requires a primary key: LakeSoul has no row identity in this table"
                )
            }
            Self::Cdc => write!(
                f,
                "UPDATE is not supported on a CDC LakeSoul table: changes are written as CDC events"
            ),
            Self::AppendOnly => {
                write!(f, "UPDATE is not supported on an appendOnly LakeSoul table")
            }
            Self::CustomMergeOperator => write!(
                f,
                "UPDATE is not supported on a table with a non-overwrite merge operator"
            ),
        }
    }
}

impl std::error::Error for UpdateUnsupported {}

/// The primary-metadata snapshot one statement is planned against.
///
/// It carries the table identity the snapshot belongs to, so a scan can bind
/// to it only for that table and a same-name table created after a DROP is
/// never read through it.
#[derive(Debug, Clone)]
pub struct FixedSnapshot {
    pub table_id: String,
    pub table_namespace: String,
    pub table_name: String,
    /// The durable definition the statement was analysed against. Scans and
    /// the writer require the table they run against to match it exactly, so a
    /// same-`table_id` schema/property change cannot be committed against a
    /// different definition than the rows were computed from.
    pub table_info: std::sync::Arc<lakesoul_metadata_proto::entity::TableInfo>,
    /// Latest published version of every partition, as read from the primary.
    /// Shared, not copied: every scan of the target table replays the same
    /// partition list.
    pub partitions: std::sync::Arc<Vec<lakesoul_metadata_proto::entity::PartitionInfo>>,
    /// How the write publishes against `partitions`. UPDATE and DELETE rewrites
    /// need strict CAS (rebasing would replay rows computed from the old head);
    /// an upsert can rebase over compatible commits by regenerating the
    /// snapshot inside the metadata commit.
    pub commit_kind: FixedSnapshotCommitKind,
}

/// The publication policy a read-modify-write statement installs with its
/// snapshot. See [`FixedSnapshot::commit_kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FixedSnapshotCommitKind {
    /// Strict version comparison, no rebase (UPDATE, DELETE/MERGE rewrites).
    #[default]
    Strict,
    /// Regenerate the snapshot over compatible commits (upsert).
    Merge,
}

/// Whether two table definitions describe the same analysed table.
pub fn same_table_definition(
    left: &lakesoul_metadata_proto::entity::TableInfo,
    right: &lakesoul_metadata_proto::entity::TableInfo,
) -> bool {
    left.table_id == right.table_id
        && left.table_name == right.table_name
        && left.table_namespace == right.table_namespace
        && left.table_schema == right.table_schema
        && left.partitions == right.partitions
        && left.properties == right.properties
        && left.table_schema_arrow_ipc_json_hash == right.table_schema_arrow_ipc_json_hash
}

/// Per-statement handle to the snapshot a read-modify-write statement uses
/// for its target scans and, always, as the commit's CAS condition. A
/// session-wide `lakesoul.read.time_travel` pin overrides it for the scan
/// (so DML reads the same rows a SELECT sees) but not for the commit check.
///
/// A session installs one handle in its config. It is connection-local: a
/// front end creates a fresh handle for each connection, and the handle is
/// never shared between sessions. [`Self::set`] returns a guard that clears
/// the snapshot when the statement finishes, so a cancelled or failed
/// statement cannot leak it into the next one.
#[derive(Debug, Clone, Default)]
pub struct LakeSoulFixedSnapshot {
    snapshot: Arc<std::sync::RwLock<Option<Arc<FixedSnapshot>>>>,
}

impl LakeSoulFixedSnapshot {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self) -> Option<Arc<FixedSnapshot>> {
        self.snapshot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Install `snapshot` until the returned guard is dropped.
    pub fn set(&self, snapshot: FixedSnapshot) -> LakeSoulSnapshotGuard {
        let snapshot = Arc::new(snapshot);
        *self
            .snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(Arc::clone(&snapshot));
        LakeSoulSnapshotGuard {
            handle: self.clone(),
            installed: snapshot,
        }
    }

    pub fn clear(&self) {
        *self
            .snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    /// The snapshot installed in `session`, if any.
    pub fn from_session(
        session: &dyn datafusion::catalog::Session,
    ) -> Option<Arc<FixedSnapshot>> {
        session
            .config()
            .get_extension::<Self>()
            .and_then(|handle| handle.get())
    }
}

/// Clears the snapshot installed by [`LakeSoulFixedSnapshot::set`] on drop.
#[derive(Debug)]
pub struct LakeSoulSnapshotGuard {
    handle: LakeSoulFixedSnapshot,
    installed: Arc<FixedSnapshot>,
}

impl Drop for LakeSoulSnapshotGuard {
    fn drop(&mut self) {
        let mut current = self
            .handle
            .snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if current
            .as_ref()
            .is_some_and(|snapshot| Arc::ptr_eq(snapshot, &self.installed))
        {
            *current = None;
        }
    }
}

/// One statement's staged write, handed to an open transaction block instead of
/// being published.
#[derive(Debug, Clone)]
pub struct StagedWrite {
    /// The table definition the statement wrote against.
    pub table_info: Arc<lakesoul_metadata_proto::entity::TableInfo>,
    /// One `data_commit_info` per partition, in the order the statement wrote
    /// them. `COMMIT` publishes them and keeps that order: merge-on-read reads
    /// the partition snapshot as version order.
    ///
    /// A rewrite (SQL `UPDATE`/`DELETE`) stages one commit per rewritten
    /// partition with `CommitOp::UpdateCommit`: its `Del` operations name the
    /// published paths the statement replaced and its `Add` operations the
    /// files it wrote. That commit's snapshot replaces the partition's file
    /// set instead of extending it, and the block's `COMMIT` publishes the
    /// replacement as an update so incrementals rebuild.
    pub data_commits: Vec<lakesoul_metadata_proto::entity::DataCommitInfo>,
    /// The partition versions the statement was validated against.
    ///
    /// `None` for an append-only write: its files are disjoint from every other
    /// writer's, so no version can conflict.
    pub expected: Option<Vec<lakesoul_metadata_proto::entity::PartitionInfo>>,
    /// Rows written per partition, recorded alongside the staged commit for
    /// write accounting.  Index maintenance is deferred and does not consume
    /// this from the write path.
    pub rows: Vec<(String, u64)>,
}

/// Where a transaction block collects the writes it will publish.
#[async_trait::async_trait]
pub trait StagedWriteSink: Send + Sync {
    /// Lock a resolved table for the lifetime of this client transaction.
    async fn lock_table(
        &self,
        _client: &lakesoul_metadata::MetaDataClientRef,
        _table: &lakesoul_metadata_proto::entity::TableInfo,
    ) -> datafusion::error::Result<()> {
        Ok(())
    }

    /// Records one statement's output in the open block.
    ///
    /// Called once per statement, after its files are fully written. The block
    /// owns the files the statement created from then on: only its `COMMIT`
    /// publishes them, and only its `ROLLBACK` (or its failure) deletes them.
    /// A rewrite's `Del` operations name published files instead; the block
    /// never owns those, and they are never unlinked.
    fn stage(&self, write: StagedWrite) -> datafusion::error::Result<()>;

    /// The block's staged commits for one table, in statement order.
    ///
    /// A scan of that table must include them: the block's own statements read
    /// what its earlier statements wrote (`read-your-writes`), instead of
    /// validating against the published state and duplicating a key. Outside a
    /// block - or for a front end that cannot be read back - this is empty.
    fn staged_commits(
        &self,
        table_id: &str,
    ) -> Vec<lakesoul_metadata_proto::entity::DataCommitInfo> {
        let _ = table_id;
        Vec::new()
    }

    /// Whether the block has staged any write at all.
    ///
    /// Logical rewrites that assume they can see every row of a table (the
    /// vector/text index pushdowns drop the ordering or the score expression)
    /// must stay off while a block writes: its rows are not published yet.
    fn has_staged_writes(&self) -> bool {
        false
    }
}

/// Handle a front end installs for the duration of a transaction block.
///
/// Cloning shares the value. A session installs one handle in its config; the
/// front end installs a sink when a block opens and clears it when the block
/// ends, and the writer stages its output while a sink is installed.
#[derive(Clone, Default)]
pub struct LakeSoulDeferredCommit {
    sink: Arc<std::sync::Mutex<Option<Arc<dyn StagedWriteSink>>>>,
}

impl fmt::Debug for LakeSoulDeferredCommit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let installed = self
            .sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some();
        f.debug_struct("LakeSoulDeferredCommit")
            .field("installed", &installed)
            .finish()
    }
}

impl LakeSoulDeferredCommit {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the open block has staged any write.
    pub fn has_staged_writes(&self) -> bool {
        self.get().is_some_and(|sink| sink.has_staged_writes())
    }

    /// The sink of the open block, if there is one.
    pub fn get(&self) -> Option<Arc<dyn StagedWriteSink>> {
        self.sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Installs `sink` for the open block.
    ///
    /// There is no destructor: the block ends in the statement hook, which
    /// clears the sink, not in a scope the writer could end.
    pub fn set(&self, sink: Arc<dyn StagedWriteSink>) {
        *self
            .sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(sink);
    }

    pub fn clear(&self) {
        *self
            .sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    /// The sink installed in `session`, if a block is open.
    pub fn from_session(
        session: &dyn datafusion::catalog::Session,
    ) -> Option<Arc<dyn StagedWriteSink>> {
        Self::from_config(session.config())
    }

    /// The sink installed in `config`, for execute-time contexts that only have
    /// the session configuration.
    pub fn from_config(
        config: &datafusion::prelude::SessionConfig,
    ) -> Option<Arc<dyn StagedWriteSink>> {
        config
            .get_extension::<Self>()
            .and_then(|handle| handle.get())
    }

    /// The sink installed in `context`, for callers that hold the session
    /// rather than its `Session` view.
    pub fn from_context(
        context: &datafusion::prelude::SessionContext,
    ) -> Option<Arc<dyn StagedWriteSink>> {
        Self::from_config(context.state().config())
    }
}

/// Whether the table behind a logical `TableSource` has staged writes in the
/// connection's open transaction block.
///
/// Logical rewrites that replay the published snapshot (the vector/text index
/// pushdowns drop the ordering or the score expression) must not run then.
/// True when the table source behind a scan reads a pinned snapshot.
///
/// Vector/text indexes describe the latest published files, so a pinned plan
/// must keep its exact distance sort instead of being rewritten to an index
/// ordering that cannot see the old files.
pub fn table_source_is_pinned_read(
    source: &std::sync::Arc<dyn datafusion::logical_expr::TableSource>,
) -> bool {
    source
        .downcast_ref::<datafusion::datasource::default_table_source::DefaultTableSource>(
        )
        .and_then(|source| {
            source
                .table_provider
                .downcast_ref::<crate::datasource::table_provider::LakeSoulTableProvider>(
                )
        })
        .is_some_and(|provider| provider.is_pinned_read())
}

pub fn table_source_has_staged_writes(
    source: &std::sync::Arc<dyn datafusion::logical_expr::TableSource>,
) -> bool {
    source
        .downcast_ref::<datafusion::datasource::default_table_source::DefaultTableSource>(
        )
        .and_then(|source| {
            source
                .table_provider
                .downcast_ref::<crate::datasource::table_provider::LakeSoulTableProvider>(
                )
        })
        .is_some_and(|provider| provider.block_has_staged_writes())
}

/// Deletes the files a block created: `ROLLBACK` and a failed `COMMIT` must
/// leave no object behind.
///
/// Only `add` operations name files the block created; a `del` names a
/// published file a rewrite replaced, which must never be unlinked (older
/// snapshots may still reference it, and GC owns it). Existing writers always
/// write fresh paths, so filtering by operation is exact rather than a
/// heuristic. The object store comes from `session`'s runtime. A file that is
/// already gone is not an error, and a failure here is the caller's to log:
/// the files are unreferenced, so GC is the backstop.
pub async fn discard_staged_writes(
    session: &datafusion::prelude::SessionContext,
    writes: &[StagedWrite],
) -> datafusion::error::Result<()> {
    let mut paths = Vec::new();
    for write in writes {
        for commit in &write.data_commits {
            for file in &commit.file_ops {
                if file.file_op() == lakesoul_metadata_proto::entity::FileOp::Add {
                    paths.push(file.path.clone());
                }
            }
        }
    }
    if paths.is_empty() {
        return Ok(());
    }
    let context = session.task_ctx();
    crate::datasource::file_format::remove_files(&context, &paths).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray,
    };
    use arrow::compute::{CastOptions, cast_with_options};
    use arrow::datatypes::DataType;

    use super::WriteViolation;

    /// The SQLSTATE a strict cast of `array` to `to` fails with. The overflow
    /// split matches `arrow-cast` messages, so this runs the real kernel.
    fn cast_sqlstate(array: ArrayRef, to: DataType) -> &'static str {
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let error = cast_with_options(&array, &to, &options).expect_err("the cast fails");
        WriteViolation::from_runtime_arrow(&error)
            .unwrap_or_else(|| panic!("unclassified cast failure: {error:?}"))
            .sqlstate()
    }

    #[test]
    fn runtime_casts_separate_out_of_range_from_invalid_text() {
        let big = Arc::new(Int64Array::from(vec![3_000_000_000])) as ArrayRef;
        assert_eq!(cast_sqlstate(big, DataType::Int32), "22003");
        let huge = Arc::new(Float64Array::from(vec![1e20])) as ArrayRef;
        assert_eq!(cast_sqlstate(huge, DataType::Int64), "22003");
        let decimal = Arc::new(
            Decimal128Array::from(vec![123_456_789])
                .with_precision_and_scale(12, 0)
                .unwrap(),
        ) as ArrayRef;
        assert_eq!(
            cast_sqlstate(Arc::clone(&decimal), DataType::Decimal128(5, 0)),
            "22003"
        );
        assert_eq!(cast_sqlstate(decimal, DataType::Int8), "22003");
        let text = Arc::new(StringArray::from(vec!["abc"])) as ArrayRef;
        assert_eq!(cast_sqlstate(text, DataType::Int32), "22P02");
    }

    #[test]
    fn decimal_precision_overflow_is_out_of_range() {
        let negative = Arc::new(
            Decimal128Array::from(vec![-123_456_789])
                .with_precision_and_scale(12, 0)
                .unwrap(),
        ) as ArrayRef;
        assert_eq!(cast_sqlstate(negative, DataType::Decimal128(5, 0)), "22003");
        let scaled = Arc::new(
            Decimal128Array::from(vec![12_345])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ) as ArrayRef;
        assert_eq!(cast_sqlstate(scaled, DataType::Decimal128(3, 2)), "22003");
    }

    #[test]
    fn runtime_arithmetic_failures_keep_their_class() {
        use arrow::error::ArrowError;
        let sqlstate = |error: ArrowError| {
            WriteViolation::from_runtime_arrow(&error)
                .map(|violation| violation.sqlstate())
        };
        assert_eq!(sqlstate(ArrowError::DivideByZero), Some("22012"));
        assert_eq!(
            sqlstate(ArrowError::ArithmeticOverflow("1 + 1".into())),
            Some("22003")
        );
        assert_eq!(sqlstate(ArrowError::ComputeError("other".into())), None);
    }
}
