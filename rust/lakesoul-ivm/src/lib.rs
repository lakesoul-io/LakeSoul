// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

#![recursion_limit = "512"]

//! LakeSoul incremental materialized view runtime.
//!
//! See [README.md](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/lakesoul-ivm/README.md)
//! for the SQL entry contract, the supported query shapes and the derived
//! column names.
//!
//! This crate builds the IVM layer on top of the LakeSoul metadata primitives:
//! an `ivm` PostgreSQL schema for view specs and cursors, internal LakeSoul
//! tables for materialized views and state, and a refresh engine that consumes
//! the source changelog by partition version.
//!
//! The typed view kinds include `SUM`/`COUNT` ([`runtime::SumCountView`]),
//! `MIN`/`MAX` backed by a value-count state table
//! ([`runtime::MinMaxView`]), `COUNT(DISTINCT)`/`SUM(DISTINCT)` sharing that
//! state table ([`runtime::DistinctAggView`]), `ROW_NUMBER()` maintained by
//! recomputing the affected partitions ([`runtime::WindowView`]),
//! `SEMI`/`ANTI` joins recomputing the affected left rows
//! ([`runtime::SemiAntiView`]), inner equi-joins ([`runtime::JoinView`]) and
//! the outer-join view kinds. The typed runtime also has append-only paths for
//! callers that build specs directly; the SQL entry requires keyed sources
//! and uses the Tier-2 fallback for unsupported shapes. Refreshes are
//! incremental and replay safe: every window is recorded in `ivm.epochs` (see
//! `EPOCH.md`), so a retry skips data that is already written. A view whose
//! source history cannot be consumed incrementally (updates/deletes in the
//! window, or an unaligned cursor rewind) can be rebuilt from the full source
//! state with [`runtime::IvmRuntime::rebuild_sum_count`] /
//! [`runtime::IvmRuntime::rebuild_join`].
//!
//! All view kinds are type generic: aggregate group keys and `MIN`/`MAX`/
//! DISTINCT values may be any number of columns of any type (`SUM` values must
//! be numeric, `count` results are `Int64`), join keys and semi/anti join keys
//! may be several columns of any equality-comparable type with arbitrary
//! payloads, semi/anti joins may add arbitrary left/right comparison
//! conditions on top of their equality keys and project a subset of the left
//! columns, and window partition/order keys may be strings or any other
//! sortable type, projection/filter views mirror the rows that pass their
//! conditions, `UNION ALL` merges several same-schema sources with a source
//! index, and a top-k view keeps the best `limit` rows of every group. Group
//! keys and window partition keys may be NULL (NULL groups with NULL,
//! following SQL); the keyed state/MV lookups encode a NULL key with the
//! Arrow row format and match it against the same encoded key, so a NULL
//! group does not force a full scan. Row identities (source primary keys used
//! by keyed views) must be non-nullable. An inner join over two
//! keyed sources keeps a retractable output keyed by both row identities, so
//! upserts, deletes and join-key changes on either side are reflected.
//!
//! Internal tables can also be exposed to DataFusion directly: a
//! [`runtime::IvmRuntime::table_provider`] (or its as-of / pinned-epoch
//! variants) scans the table on demand with projection pushdown and hides CDC
//! tombstones.
//!
//! The crate does not embed a refresh trigger or scheduler. A refresh is an
//! ordinary, idempotent statement or API call; an external orchestrator decides
//! when to run it. Historical partitions are backfilled through the normal
//! batch path, while new partitions are maintained incrementally. Sources
//! advance independently: a refresh may read different source tables at
//! different versions, exactly like a direct query at that moment; it does not
//! invent a cross-table transaction boundary.
//!
//! A keyed source may declare a CDC change column through
//! [`table::IvmTableOptions::with_cdc_column`] (persisted as the LakeSoul
//! `lakesoul_cdc_change_column` property): `delete` values retract a row, and
//! the surviving tombstones are excluded from rebuilds and from the retraction
//! lookup. Sources without one fall back to the internal `rowKinds` column.
//!
//! # Keyed lookups and the local disk cache
//!
//! A keyed refresh probes state tables by primary key.  The persistent lookup
//! builds a sorted per-file key index and keeps it in the process-wide local
//! disk cache.  The index tier has its own `LAKESOUL_INDEX_SSD_BYTES` budget
//! (default 1 GiB; set it to 0 to disable the index tier) rooted at
//! `LAKESOUL_CACHE_PATH`; `LAKESOUL_CACHE=0` disables all disk tiers.
//! `LAKESOUL_CACHE_SIZE` sizes only the data-page cache.  Without the index
//! tier, every keyed probe falls back to reading the selected file groups
//! (which may already be bucket-pruned when the state table is bucketed; the
//! runtime logs a warning when that happens), so an incremental refresh can
//! read the selected files or full source instead of only the changed keys.
//! Enable the index tier wherever incremental views are maintained.
//!
//! # Retention
//!
//! A refresh can only consume a source commit window while its history is
//! retained: cursors are persisted as partition versions, and the changelog
//! read resolves those versions through `partition_info` / `data_commit_info`.
//! LakeSoul does not delete history by default, but the opt-in cleanup
//! facilities do:
//!
//! * `partition.ttl` / `compaction.ttl` (Flink async clean job, Spark
//!   `CleanExpiredData`) delete old `partition_info` versions and their files;
//! * `cleanOldCompaction` deletes the files of older compaction versions;
//! * `dataExpiredTime` drives the async discard/compaction cleanup.
//!
//! The SQL entry rejects a user-visible source or target that carries
//! `partition.ttl` when a view is first registered, because the Flink TTL job
//! drops a whole partition without a changelog event and an incremental view
//! could keep its old rows. IVM-created internal tables never set
//! `partition.ttl`; a property added later is ignored, as is a property added
//! to an already registered view.
//!
//! The supported cleanup path is the Flink `NewCleanJob`: it keeps partition
//! versions inside `dataExpiredTime` together with the files and
//! `data_commit_info` rows referenced by those versions. Older history can be
//! removed once no cursor or pending epoch needs it; in that case the view
//! rebuilds from the current state. The legacy Spark `CleanExpiredData` and
//! `cleanOldCompaction` paths are not covered.
//!
//! The Flink `NewCleanJob` is cursor aware: for each source table and
//! partition it retains every version at or after the oldest
//! `ivm.cursors.last_version` of a view consuming that partition, in addition
//! to the `dataExpiredTime`, pinned and latest rules.  A view may therefore
//! refresh less often than the clean job's retention window; once every
//! consumer advances past a version, the next cleanup cycle can reclaim it.
//! Versions recorded as a pending epoch's before image
//! (`ivm.pending_versions`) are kept until the epoch commits, aborts or is
//! rebuilt.  `ivm.source_streams` exposes the per-partition cursor watermark
//! and lag for alerting.

pub mod config;
#[cfg(feature = "distributed")]
pub mod distributed;
pub mod error;
pub mod executor;
pub mod external;
pub mod inventory;
pub mod metadata;
mod observability;
mod provider;
pub mod runtime;
pub mod sql;
pub mod table;

pub use config::{IvmOptions, IvmRuntimeConfig, StateIndexMode};
pub use error::Result;
pub use executor::{IvmExecution, IvmExecutionAction, IvmSqlExecutor};
pub use external::{
    ExternalSourceResolver, ExternalSourceSpec, IVM_EXT_ID_COLUMN,
    NoExternalSourceResolver,
};
pub use inventory::{
    InventoryOptions, InventoryTotals, RoleTotal, SourceRef, StateInventory,
    TableFootprint, ViewInventory,
};
pub use lakesoul_io::file_format::PhysicalFormat;
pub use metadata::{
    BeginEpoch, Consumer, Cursor, EpochRecord, EpochStatus, IvmMetadata,
    PartitionVersion, SourceVersionRange, StateRole, StateTable, StateVersion, ViewInfo,
};
pub use provider::{IvmReadMode, IvmTableProvider};
pub use runtime::{
    ApproxDistinctView, ApproxPercentileView, ArrayAggView, BoolAggKind, BoolAggView,
    ChainPolicy, CompareOp, ComputedAggArg, ComputedAggResult, ComputedAggView,
    CrossJoinView, DistinctAggKind, DistinctAggView, DropViewOptions, DropViewReport,
    FanOutView, FullJoinView, GroupingColumn, IVM_AVG_COLUMN, IVM_COUNT_COLUMN,
    IVM_CUME_DIST_COLUMN, IVM_DENSE_RANK_COLUMN, IVM_FANOUT_POS_COLUMN,
    IVM_FIRST_VALUE_COLUMN, IVM_GROUP_ROW_COLUMN, IVM_GROUPING_COLUMN, IVM_LAG_COLUMN,
    IVM_LAST_VALUE_COLUMN, IVM_LEAD_COLUMN, IVM_MEDIAN_COLUMN, IVM_NONNULL_COUNT_COLUMN,
    IVM_NTH_VALUE_COLUMN, IVM_NTILE_COLUMN, IVM_PAIR_IDENTITY_COLUMN,
    IVM_PERCENT_RANK_COLUMN, IVM_RANK_COLUMN, IVM_ROW_COUNT_COLUMN,
    IVM_ROW_NUMBER_COLUMN, IVM_SOURCE_COLUMN, IVM_STDDEV_COLUMN, IVM_SUM_COLUMN,
    IVM_VALUE_COLUMN, IVM_VALUE_COUNT_COLUMN, IVM_VARIANCE_COLUMN, IvmRuntime,
    JoinKeyExprs, JoinOutputColumn, JoinSide, JoinView, LeftAggregateView, LeftJoinView,
    LookupChainColumn, LookupChainSource, LookupChainStep, LookupChainView,
    LookupJoinView, MAX_APPEND_ONLY_MULTI_JOIN_SOURCES, MAX_KEYED_MULTI_JOIN_SOURCES,
    MedianView, MinMaxKind, MinMaxView, MultiAggSpec, MultiAggView, MultiJoinColumn,
    MultiJoinCondition, MultiJoinKey, MultiJoinSource, MultiJoinView, MultiLookupColumn,
    MultiLookupJoinView, MultiLookupRight, MultiWindowView, PartitionScope,
    RefreshAction, RowScalarView, RowView, SemiAntiCondition, SemiAntiView,
    StringAggView, SumCountView, TopKView, UnionAllView, UnionDistinctView, UnionSource,
    UnionSourceSpec, ValueResultKind, VarianceKind, VarianceView, ViewRefresh, ViewSpec,
    WindowColumn, WindowFunction, WindowGroupSpec, WindowView,
    approx_distinct_groups_mv_schema_for, approx_distinct_mv_schema_for,
    approx_distinct_output_column, approx_percentile_groups_mv_schema_for,
    approx_percentile_mv_schema_for, approx_percentile_output_column, array_agg_column,
    array_agg_expr_mv_schema_for, array_agg_groups_mv_schema_for,
    array_agg_mv_schema_for, array_agg_output_column, avg_mv_schema_for,
    bool_agg_groups_mv_schema_for, bool_agg_mv_schema_for, bool_agg_output_column,
    computed_agg_mv_schema_for, cross_join_view_schema_for,
    distinct_agg_groups_mv_schema_for, distinct_agg_mv_schema,
    distinct_agg_mv_schema_for, fanout_mv_schema_for, full_join_view_schema_for,
    full_join_view_schema_with_keys, grouping_sets_mv_schema_for,
    install_keyed_lookup_planner, join_condition_column_name, join_key_expression_name,
    join_view_schema_for, join_view_schema_with_keys, keyed_join_output_primary_keys,
    keyed_join_view_schema_for, keyed_join_view_schema_with_keys,
    left_aggregate_mv_schema_for, left_aggregate_mv_schema_with_outputs,
    left_join_view_schema_for, left_join_view_schema_with_keys,
    lookup_chain_mv_schema_for, lookup_chain_step_id_column, lookup_join_view_schema_for,
    median_groups_mv_schema_for, median_mv_schema_for, min_max_expr_mv_schema_for,
    min_max_groups_mv_schema_for, min_max_mv_schema, min_max_mv_schema_for,
    min_max_state_schema, multi_agg_mv_schema_for, multi_agg_state_schema_for,
    multi_join_append_schema_for, multi_join_mv_schema_for, multi_join_primary_keys,
    multi_join_source_limit, multi_lookup_join_mv_schema_for, multi_window_mv_schema_for,
    multi_window_mv_schema_for_with_payload, nullable_join_key_schema,
    row_expr_mv_schema_for, row_mv_schema_for, semi_anti_mv_schema,
    semi_anti_mv_schema_for, string_agg_column, string_agg_expr_mv_schema_for,
    string_agg_groups_mv_schema_for, string_agg_mv_schema_for, string_agg_output_column,
    sum_count_groups_mv_schema_for, sum_count_mv_schema, sum_count_mv_schema_for,
    sum_expr_mv_schema_for, top_k_expr_mv_schema_for, top_k_mv_schema_for,
    union_all_mv_schema_for, union_distinct_mv_schema_for, union_output_schema_for,
    value_count_groups_state_schema_for, value_count_mv_schema,
    value_count_mv_schema_for, value_count_state_expr_schema_for,
    value_count_state_schema, value_count_state_schema_for,
    variance_groups_mv_schema_for, variance_mv_schema_for,
    wide_full_join_view_schema_with_identity,
    wide_full_join_view_schema_with_identity_and_keys, wide_join_view_schema_for,
    wide_join_view_schema_with_keys, wide_keyed_join_view_schema_for,
    wide_keyed_join_view_schema_with_keys, wide_left_join_view_schema_with_identity,
    wide_left_join_view_schema_with_identity_and_keys, wide_lookup_join_view_schema_for,
    wide_outer_join_view_schema_for, wide_outer_join_view_schema_with_keys,
    window_aggregate_mv_schema_for, window_columns_mv_schema_for,
    window_columns_mv_schema_for_with_payload, window_key, window_mv_schema,
    window_mv_schema_for, window_ranking_mv_schema_for, window_value_mv_schema_for,
};
pub use runtime::{enable_partition_stats, state_partition_stats};
pub use sql::{AnalyzeRequest, AnalyzedView, analyze_select, definition_hash};
pub use table::{
    IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IvmTable, IvmTableOptions, create_ivm_table,
};

pub(crate) fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_millis() as i64
}
