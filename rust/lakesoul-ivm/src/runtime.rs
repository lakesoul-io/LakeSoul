// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The IVM refresh runtime.
//!
//! A view is described by a [`ViewSpec`] persisted in `ivm.views`; the runtime
//! consumes the source changelog by partition version (P0-2) and writes the
//! resulting deltas into the materialized view table as one
//! `delete(old) + insert(new)` commit per affected key. Refreshes are
//! idempotent per cursor: the cursor only advances once its delta has been
//! committed.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{ArrayRef, BinaryArray, BinaryBuilder};
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use arrow_array::Array;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::CatalogProvider;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, ScalarValue};
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::logical_expr::when;
use datafusion::logical_expr::{ExprSchemable, Operator};
use datafusion::prelude::{DataFrame, Expr, JoinType, SessionContext, col, lit};
use futures::future::BoxFuture;
use lakesoul_io::constant::DEFAULT_PARTITION_DESC;
use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata_proto::entity::PartitionInfo;
use rootcause::report;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::metadata::{
    BeginEpoch, CommitPlan, Consumer, Cursor, EpochRecord, IvmMetadata, PartitionVersion,
    SourceVersionRange, StateRole, StateTable, StateVersion,
};
use crate::provider::IvmTableProvider;
pub use crate::table::{IVM_EPOCH_COLUMN, IVM_FANOUT_POS_COLUMN, IVM_ROW_KINDS_COLUMN};
pub const IVM_GROUP_ROW_COLUMN: &str = "__ivm_group_row";
pub const IVM_ROW_COUNT_COLUMN: &str = "__ivm_row_count";
use crate::external::{ExternalSourceResolver, ExternalSourceSpec};
use crate::table::{
    IvmTable, IvmTableOptions, PartitionFiles, create_ivm_table, internal_file_format,
    parse_partition_values,
};

mod aggregates;
mod chain;
mod cleanup;
pub(crate) mod external_join;
mod fallback;
mod fanout;
pub(crate) mod join_state;
mod joins;
pub(crate) mod keyed_plan;
pub use keyed_plan::IvmKeyedLookupRule;
pub use keyed_plan::{enable_partition_stats, state_partition_stats};

/// Physical planner for the keyed-lookup logical extension node.
///
/// The embedding session registers it with the default physical planner so a
/// keyed state lookup is planned as one node whose child is the contribution
/// subtree, instead of a nested `DistributedExec` built from a `DataFrame`.
pub fn keyed_lookup_extension_planner()
-> std::sync::Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync> {
    std::sync::Arc::new(keyed_plan::IvmKeyedLookupExtensionPlanner)
}
mod lookup_chain;
mod multi_join;
mod recompute;
mod rows;
mod semi_anti;
mod sink;
mod unions;
mod windows;

pub use self::aggregates::*;
pub use self::chain::*;
pub use self::cleanup::{DropViewOptions, DropViewReport};
pub use self::external_join::*;
pub use self::fallback::*;
pub use self::fanout::*;
pub use self::joins::*;
pub use self::lookup_chain::*;
pub use self::multi_join::*;
pub use self::recompute::*;
pub use self::rows::*;
pub use self::semi_anti::*;
pub use self::sink::*;
pub use self::unions::*;
pub use self::windows::*;

pub(crate) use self::joins::{join_side_alias, wide_pair_alias};

/// The `SUM` column of a [`sum_count_mv_schema`] materialized view.
pub const IVM_SUM_COLUMN: &str = "sum_v";

/// The `COUNT` column of a [`sum_count_mv_schema`] materialized view.
pub const IVM_COUNT_COLUMN: &str = "count_v";

/// The average column of an [`avg_mv_schema_for`] materialized view
/// (`AVG(value_column)`).
pub const IVM_AVG_COLUMN: &str = "avg_v";

/// The count of non-NULL values in a [`sum_count_mv_schema`] state row. It is
/// what lets an all-NULL group sum to NULL instead of 0, matching SQL `SUM`.
pub const IVM_NONNULL_COUNT_COLUMN: &str = "__ivm_nonnull_count";

/// The value column of a [`min_max_mv_schema`] materialized view and of the
/// value-count state table.
pub const IVM_VALUE_COLUMN: &str = "value";

/// The value-count column of the MIN/MAX state table.
pub const IVM_VALUE_COUNT_COLUMN: &str = "value_count";

/// The row-number column of a `ROW_NUMBER()` [`WindowView`] materialized view.
pub const IVM_ROW_NUMBER_COLUMN: &str = "row_number";

/// The bucket column of an `NTILE()` [`WindowView`] materialized view.
pub const IVM_NTILE_COLUMN: &str = "ntile";

/// The column of a `PERCENT_RANK()` [`WindowView`] materialized view.
pub const IVM_PERCENT_RANK_COLUMN: &str = "percent_rank";

/// The column of a `CUME_DIST()` [`WindowView`] materialized view.
pub const IVM_CUME_DIST_COLUMN: &str = "cume_dist";

/// The variance column of a [`VarianceView`] materialized view.
pub const IVM_VARIANCE_COLUMN: &str = "variance_v";

/// The standard-deviation column of a [`VarianceView`] materialized view.
pub const IVM_STDDEV_COLUMN: &str = "stddev_v";

/// The median column of a [`MedianView`] materialized view.
pub const IVM_MEDIAN_COLUMN: &str = "median_v";

/// The source index column of a [`UnionAllView`] materialized view.
pub const IVM_SOURCE_COLUMN: &str = "__ivm_source";

/// The non-null row identity a derived outer-join step materializes: the
/// right side's primary keys encoded as a collision-free string (the left
/// keys are already non-null).  A consumer can then read the step as a keyed
/// source.
pub const IVM_PAIR_IDENTITY_COLUMN: &str = "__ivm_pair_id";

/// The grouping-set index of a `GROUPING SETS` row.
pub const IVM_GROUPING_COLUMN: &str = "__ivm_grouping";

/// The internal rank column of a [`TopKView`] computation (not materialized).
const IVM_TOP_K_RANK_COLUMN: &str = "__ivm_rank";

/// The rank column of a `RANK()` [`WindowView`] materialized view.
pub const IVM_RANK_COLUMN: &str = "rank";

/// The rank column of a `DENSE_RANK()` [`WindowView`] materialized view.
pub const IVM_DENSE_RANK_COLUMN: &str = "dense_rank";

/// The value column of a `LAG()` [`WindowView`] materialized view.
pub const IVM_LAG_COLUMN: &str = "lag_v";

/// The value column of a `LEAD()` [`WindowView`] materialized view.
pub const IVM_LEAD_COLUMN: &str = "lead_v";

/// The value column of a `FIRST_VALUE()` [`WindowView`] materialized view.
pub const IVM_FIRST_VALUE_COLUMN: &str = "first_value_v";

/// The value column of a `LAST_VALUE()` [`WindowView`] materialized view.
pub const IVM_LAST_VALUE_COLUMN: &str = "last_value_v";

/// The value column of a `NTH_VALUE()` [`WindowView`] materialized view.
pub const IVM_NTH_VALUE_COLUMN: &str = "nth_value_v";

/// Whether a [`MinMaxView`] maintains the minimum or the maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MinMaxKind {
    /// The minimum value per group.
    Min,
    /// The maximum value per group.
    Max,
}

/// The distinct aggregate a [`DistinctAggView`] maintains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DistinctAggKind {
    /// `COUNT(DISTINCT value_column)` per group.
    Count,
    /// `SUM(DISTINCT value_column)` per group.
    Sum,
}

/// One field of a [`ViewSpec::FanOut`] element struct.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FanOutFieldSpec {
    /// The field name.
    pub name: String,
    /// The encoded field type ([`encode_data_type`]).
    pub result: String,
}

/// The persisted description of a view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ViewSpec {
    /// `group_key`, `SUM(value_column)` and `COUNT(*)` over the source
    /// changelog. Append-only sources contribute every row; a source with a
    /// primary key is treated as upsert and retracts the previous version of
    /// each changed row (`rowKinds='delete'` rows retract only).
    SumCount {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The summed column; `None` means `SUM(0)`, i.e. count only.
        value_column: Option<String>,
        /// The summed expression, when the argument is not a plain column
        /// (e.g. `SUM(v * 2)`); mutually exclusive with `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// The non-NULL count column of a `COUNT(column)` aggregate; `None`
        /// falls back to `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count_column: Option<String>,
        /// The `FILTER (WHERE ...)` predicate of the materialized aggregates
        /// (SUM/AVG/COUNT(column)); `None` when they are unfiltered.  Row
        /// counts (and so the groups themselves) stay unfiltered.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        aggregate_filter: Option<String>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized aggregate
        /// columns (`sum_v`, `count_v`, the non-NULL count and the group
        /// keys).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
        /// `true` for `AVG(value_column)`: the MV additionally exposes the
        /// average as [`IVM_AVG_COLUMN`].
        #[serde(default)]
        average: bool,
    },
    /// Inner equi-join of the append-only changelogs of two sources, appended
    /// to an append-only output table.
    Join {
        /// The view id.
        view_id: String,
        /// The left source table id.
        left_table_id: String,
        /// The right source table id.
        right_table_id: String,
        /// The append-only output table id.
        output_table_id: String,
        /// The equi-join keys, present in both sources.
        #[serde(default, alias = "join_key", deserialize_with = "de_group_keys")]
        join_keys: Vec<String>,
        /// The right source's key columns when they differ from the left
        /// ones; empty means the keys share their names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered key expressions aligned with `join_keys`; empty means
        /// every key is a same-named column of both sources.
        #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
        key_exprs: JoinKeyExprs,
        /// The payload column of the left source.
        left_value: String,
        /// The payload column of the right source.
        right_value: String,
        /// The wide output columns beyond the join keys; empty means the
        /// compact `left_value` / `right_value` shape.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// The compact payload names the select list renamed, in
        /// `left_value` / `right_value` order; empty means the payload
        /// columns keep their own names.  A derived step materializes
        /// them under these names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_names: Vec<String>,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// An optional filter over the joined pair's payload columns
        /// (`left_value` / `right_value` or the wide output columns), for
        /// non-equality join conditions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pair_filter: Option<String>,
        /// Optional keyed output state table, mirroring the output schema and keys.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_table_id: Option<String>,
        /// Whether a NULL join key matches another NULL join key
        /// (`IS NOT DISTINCT FROM` keys).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        null_safe: bool,
    },
    /// A keyed lookup join with several 1:1 right sources that share one
    /// set of join keys.  The left side keeps one join-key index, so a right
    /// change maps back to affected left rows without scanning the left table.
    MultiLookupJoin {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The join keys, shared by every right source.
        join_keys: Vec<String>,
        /// The right sources in output order.
        rights: Vec<MultiLookupRight>,
        /// The materialized columns; source 0 is the left, source `i + 1`
        /// is `rights[i]`.
        output_columns: Vec<MultiLookupColumn>,
    },
    /// `LEFT JOIN` over two keyed sources: every left row with all its
    /// matching right rows (a NULL-padded row when nothing matches).
    ///
    /// The output is keyed by the pair of row identities, so the right primary
    /// keys are NULL for an unmatched left row.
    LeftJoin {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The right source table id (keyed).
        right_table_id: String,
        /// The output table id, keyed by both row identities.
        output_table_id: String,
        /// The equi-join keys, present in both sources.
        #[serde(default, alias = "join_key", deserialize_with = "de_group_keys")]
        join_keys: Vec<String>,
        /// The right source's key columns when they differ from the left
        /// ones; empty means the keys share their names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered key expressions, aligned with `join_keys`; an empty
        /// entry means that key is a plain column of that side.
        #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
        key_exprs: JoinKeyExprs,
        /// The payload column of the left source.
        left_value: String,
        /// The payload column of the right source; NULL without a match.
        right_value: String,
        /// The wide output columns; empty means the compact
        /// `left_value` / `right_value` shape.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// The compact payload names the select list renamed, in
        /// `left_value` / `right_value` order; empty means the payload
        /// columns keep their own names.  A derived step materializes
        /// them under these names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_names: Vec<String>,
        /// Whether the view materializes a non-null row identity
        /// ([`IVM_PAIR_IDENTITY_COLUMN`], the encoded right primary keys), so
        /// its MV can be read as a keyed source: a derived outer-join step.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        identity_column: bool,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// Whether a NULL join key matches another NULL join key
        /// (`IS NOT DISTINCT FROM` keys).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        null_safe: bool,
    },
    /// `CROSS JOIN` of two keyed sources: every pair of rows, keyed by both
    /// row identities. A change on either side rewrites only the pairs of the
    /// changed identities.
    CrossJoin {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The right source table id (keyed).
        right_table_id: String,
        /// The output table id, keyed by both row identities.
        output_table_id: String,
        /// The payload column of the left source.
        left_value: String,
        /// The payload column of the right source.
        right_value: String,
        /// The wide output columns; empty means the compact
        /// `left_value` / `right_value` shape.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// The compact payload names the select list renamed, in
        /// `left_value` / `right_value` order; empty means the payload
        /// columns keep their own names.  A derived step materializes
        /// them under these names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_names: Vec<String>,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// An optional filter over the joined pair's payload columns
        /// (or the wide output columns), for cross-side join predicates.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pair_filter: Option<String>,
    },
    /// An inner equi-join of three or more sources.
    ///
    /// The join tree is flattened into a chain in post order
    /// (`((S0 ⋈ S1) ⋈ S2) ...`); every key pair connects two sources and its
    /// left endpoint precedes the right one in the chain. The output is keyed
    /// by every source's row identity (keyed sources) or append-only.
    MultiJoin {
        /// The view id.
        view_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The joined sources, in chain order.
        sources: Vec<MultiJoinSource>,
        /// The equality key pairs.
        keys: Vec<MultiJoinKey>,
        /// The output columns.
        columns: Vec<MultiJoinColumn>,
        /// The non-equality pair conditions.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        conditions: Vec<MultiJoinCondition>,
        /// The residual predicates over the joined rows.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pair_filters: Vec<MultiJoinPairFilter>,
        /// Every key comparison matches NULL with NULL (`IS NOT DISTINCT
        /// FROM`); the optimizer keeps the marker uniform across a chain.
        #[serde(default)]
        null_safe: bool,
    },
    /// An aggregate view over one source with any mix of supported aggregate
    /// functions in a single statement.
    ///
    /// The aggregates are recomputed from the affected groups' current rows
    /// (like the other unmergeable aggregates), so the mix does not need a
    /// shared incremental state.
    MultiAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The aggregates, in select order.
        aggregates: Vec<MultiAggSpec>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized columns.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
        /// The extra source a `HAVING` subquery reads, when the statement has
        /// one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having_lookup: Option<HavingLookupSpec>,
        /// Optional keyed state table for the plain SUM shape.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_table_id: Option<String>,
        /// Whether the MV itself is the per-group accumulator state.  The MV
        /// then carries the internal row count and no separate row/partial
        /// state tables are kept.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        mv_state: bool,
    },
    /// `FULL JOIN` over two keyed sources: all matching pairs plus the
    /// unmatched rows of either side (NULL-padded).
    FullJoin {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The right source table id (keyed).
        right_table_id: String,
        /// The output table id, keyed by both row identities.
        output_table_id: String,
        /// The equi-join keys, present in both sources.
        #[serde(default, alias = "join_key", deserialize_with = "de_group_keys")]
        join_keys: Vec<String>,
        /// The payload column of the left source; NULL without a match.
        left_value: String,
        /// The payload column of the right source; NULL without a match.
        right_value: String,
        /// The right source's key columns when they differ from the left
        /// ones; empty means the keys share their names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered key expressions, aligned with `join_keys`; an empty
        /// entry means that key is a plain column of that side.
        #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
        key_exprs: JoinKeyExprs,
        /// The wide output columns; empty means the compact
        /// `left_value` / `right_value` shape.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// The compact payload names the select list renamed, in
        /// `left_value` / `right_value` order; empty means the payload
        /// columns keep their own names.  A derived step materializes
        /// them under these names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_names: Vec<String>,
        /// Whether the view materializes a non-null row identity
        /// ([`IVM_PAIR_IDENTITY_COLUMN`], both sides' encoded primary keys),
        /// so its MV can be read as a keyed source: a derived full-join step.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        identity_column: bool,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// Whether a NULL join key matches another NULL join key
        /// (`IS NOT DISTINCT FROM` keys).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        null_safe: bool,
    },
    /// `LEFT JOIN` lookup: every left row with the right row its join keys
    /// reference (or NULL).
    ///
    /// The right source must be keyed by the join keys, so every left row has
    /// at most one match and the output is keyed by the left row identities.
    LookupJoin {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The right source table id (keyed by the join keys).
        right_table_id: String,
        /// The output table id, keyed by the left primary keys.
        output_table_id: String,
        /// The left equi-join keys; the output key columns.
        #[serde(default, alias = "join_key", deserialize_with = "de_group_keys")]
        join_keys: Vec<String>,
        /// The right equi-join keys, parallel to `join_keys`; empty means the
        /// keys share their names with the left side.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered key expressions, aligned with `join_keys`; an empty
        /// entry means that key is a plain column of that side.
        #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
        key_exprs: JoinKeyExprs,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the referenced right rows must satisfy; a left
        /// row whose match is filtered out keeps NULLs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// The payload column of the left source.
        left_value: String,
        /// The payload column of the right source; NULL without a match.
        right_value: String,
        /// The wide output columns; empty means the compact
        /// `left_value` / `right_value` shape.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// The compact payload names the select list renamed, in
        /// `left_value` / `right_value` order; empty means the payload
        /// columns keep their own names.  A derived step materializes
        /// them under these names.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_names: Vec<String>,
        /// Optional keyed output state table, mirroring the output schema and keys.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_table_id: Option<String>,
    },
    /// `group_key`, `MIN(value_column)` or `MAX(value_column)` over the source
    /// changelog, backed by a value-count state table.
    MinMax {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The value-count state table id.
        state_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The min/max column; `None` when the argument is an expression.
        value_column: Option<String>,
        /// The rendered min/max expression.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// Whether the minimum or the maximum is maintained.
        min_max: MinMaxKind,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized aggregate
        /// columns (`value` and the group keys).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `group_key`, `COUNT(DISTINCT value_column)` or
    /// `SUM(DISTINCT value_column)` over the source changelog, backed by the
    /// same value-count state table as [`ViewSpec::MinMax`].
    DistinctAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The value-count state table id.
        state_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The distinct value column.
        value_column: String,
        /// The distinct value columns of a multi-column
        /// `COUNT(DISTINCT a, b)`; empty for the single-column shape, which
        /// uses `value_column` and the value-count state table. A
        /// multi-column distinct count has no signed per-value state and is
        /// maintained by recomputing the affected groups.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        value_columns: Vec<String>,
        /// Whether the distinct count or the distinct sum is maintained.
        agg: DistinctAggKind,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized aggregate
        /// columns (`value` and the group keys).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `VAR_POP`/`VAR_SAMP`/`STDDEV_POP`/`STDDEV_SAMP` of a value column over
    /// a group.
    ///
    /// DataFusion computes the statistic with Welford's algorithm, which
    /// cannot be merged from signed deltas, so a refresh recomputes the
    /// affected groups from their current source rows.
    Variance {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The value column; `None` when the argument is an expression.
        #[serde(default)]
        value_column: Option<String>,
        /// The rendered value expression.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// Which statistic is maintained.
        statistic: VarianceKind,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `MEDIAN(value_column)` over a group.
    ///
    /// The median cannot be merged from signed deltas either, so it is
    /// recomputed from the affected groups' current source rows like the
    /// variance family.
    Median {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The value column; `None` when the argument is an expression.
        #[serde(default)]
        value_column: Option<String>,
        /// The rendered value expression.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `group_key`, `BOOL_AND(value)` or `BOOL_OR(value)` over the source
    /// rows; the statistic is recomputed from the affected groups.
    BoolAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The boolean value column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_column: Option<String>,
        /// A rendered value expression; mutually exclusive with
        /// `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// Whether `BOOL_AND` or `BOOL_OR` is maintained.
        bool_agg: BoolAggKind,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `group_key`, `APPROX_DISTINCT(value)` over the source rows; the
    /// statistic is recomputed from the affected groups (the sketch update is
    /// order independent, so a rebuild is consistent).
    ApproxDistinct {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The value column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_column: Option<String>,
        /// A rendered value expression; mutually exclusive with
        /// `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `group_key`, `APPROX_PERCENTILE_CONT(value, percentile)` over the
    /// source rows; the statistic is recomputed from the affected groups.
    ApproxPercentile {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The value column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_column: Option<String>,
        /// A rendered value expression; mutually exclusive with
        /// `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// The rendered percentile literal (e.g. `0.5`).
        percentile: String,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// A deterministic scalar-aggregate function over the source rows:
    /// `BIT_AND`/`BIT_OR`/`BIT_XOR`, `CORR`/`COVAR_*`, the `REGR_*` family,
    /// `PERCENTILE_CONT` and the approximate medians/weighted percentiles.
    /// The statistic is recomputed from the affected groups.
    ComputedAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The SQL aggregate function name.
        function: String,
        /// The aggregate arguments, in order.
        arguments: Vec<ComputedAggArg>,
        /// The rendered percentile literal of the ordered-set / weighted
        /// aggregates, appended after the arguments.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        percentile: Option<String>,
        /// The MV column holding the statistic.
        column: String,
        /// The result type of the aggregate.
        result: ComputedAggResult,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `STRING_AGG(value, delimiter ORDER BY keys)` over a source, maintained
    /// by recomputing the affected groups.
    StringAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The concatenated column; `None` when the argument is an
        /// expression.
        value_column: Option<String>,
        /// The rendered concatenated expression.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// The delimiter, rendered as a SQL string literal (e.g. `','`).
        delimiter: String,
        /// The rendered `ORDER BY` items inside the aggregate (required, so
        /// the concatenation is deterministic).
        #[serde(default)]
        order_by: Vec<String>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// An optional `HAVING` predicate over the materialized column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// `ARRAY_AGG(value ORDER BY keys)` over a source, maintained by
    /// recomputing the affected groups.
    ArrayAgg {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group key columns.
        #[serde(default, alias = "group_key", deserialize_with = "de_group_keys")]
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// The collected column; `None` when the argument is an expression.
        value_column: Option<String>,
        /// The rendered collected expression.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// The rendered `ORDER BY` items inside the aggregate (required, so
        /// the collected list is deterministic).
        #[serde(default)]
        order_by: Vec<String>,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    /// Window functions over a source, maintained by recomputing the
    /// affected partitions.
    Window {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The `PARTITION BY` columns.
        partition_keys: Vec<String>,
        /// The `ORDER BY` columns; empty for whole-partition aggregates.
        order_keys: Vec<String>,
        /// The rendered `ORDER BY` items (e.g. `v desc`), when they differ
        /// from the plain ascending `order_keys`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        order_by: Vec<String>,
        /// The window columns, sharing the partition and ordering.
        columns: Vec<WindowColumn>,
        /// Input columns the step also carries (a derived window step a
        /// consumer reads); empty for a window over the user's source.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_columns: Vec<String>,
        /// An optional filter applied before windowing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    /// `SEMI`/`ANTI` join of a keyed left source against a right source,
    /// maintained by recomputing the affected left rows.
    SemiAnti {
        /// The view id.
        view_id: String,
        /// The left source table id.
        left_table_id: String,
        /// The right source table id.
        right_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The equi-join key, present in both sources.
        join_keys: Vec<String>,
        /// Extra comparison conditions between a left and a right column.
        #[serde(default)]
        conditions: Vec<SemiAntiCondition>,
        /// The left columns materialized in the view; empty means all of them.
        #[serde(default)]
        output_columns: Vec<String>,
        /// `true` for `ANTI` (rows without a match), `false` for `SEMI`.
        anti: bool,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// Whether a NULL join key matches another NULL join key, as the set
        /// operations and null-aware predicates do.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        null_safe: bool,
        /// Whether left rows sharing the join keys compete for the right
        /// multiplicity: `INTERSECT ALL` keeps the first `count_r` copies and
        /// `EXCEPT ALL` the `count_l - count_r` surplus.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        count_mode: bool,
        /// The rendered aggregate call over the right columns; when present
        /// the right side contributes one value per join key (a correlated
        /// scalar subquery) instead of a row match.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_aggregate: Option<String>,
        /// The right group keys, aligned with `join_keys`; empty means the
        /// same names as `join_keys`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered comparison predicate over the left row and the
        /// aggregate output column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        match_predicate: Option<String>,
    },
    /// A left join against one aggregate row per join key (a select-list
    /// correlated scalar subquery): the MV keeps one row per left key with the
    /// aggregate value appended (NULL when the key has no right rows).
    LeftAggregate {
        /// The view id.
        view_id: String,
        /// The left source table id (keyed).
        left_table_id: String,
        /// The right source table id.
        right_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The left join keys.
        join_keys: Vec<String>,
        /// The right group keys, aligned with `join_keys`; empty means the
        /// same names as `join_keys`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered aggregate call over the right columns.
        right_aggregate: String,
        /// The MV column the aggregate value is materialized into.
        aggregate_column: String,
        /// Whether the aggregate is a COUNT, which counts zero for a left row
        /// whose key has no right rows (every other aggregate is NULL).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        count_zero: bool,
        /// The left columns materialized; the left primary keys are always
        /// contained.
        output_columns: Vec<String>,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the contributing right rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// The computed select-list expressions over the scalar subquery
        /// value, appended after the aggregate column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_exprs: Vec<LeftAggregateOutput>,
    },
    /// A left-deep chain of keyed 1:1 lookups over a base table: every base
    /// row appears once, with NULL payloads for the steps it does not match.
    LookupChain {
        /// The view id.
        view_id: String,
        /// The chain sources; index 0 is the base.
        sources: Vec<LookupChainSource>,
        /// The join steps in chain order; step `k` joins source `k + 1`.
        steps: Vec<LookupChainStep>,
        /// The materialized columns.
        output_columns: Vec<LookupChainColumn>,
        /// The materialized view table id.
        mv_table_id: String,
        /// Every step compares its keys null-safely (`IS NOT DISTINCT FROM`);
        /// the optimizer keeps the marker uniform across a chain.
        #[serde(default)]
        null_safe: bool,
    },
    /// `GROUP BY GROUPING SETS`/`ROLLUP`/`CUBE` over a keyed source with
    /// `SUM`/`COUNT`/`AVG`: the MV keeps one row per (grouping index, key
    /// tuple), and the keys a set does not group by are NULL.
    GroupingSets {
        /// The view id.
        view_id: String,
        /// The source table id (keyed).
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The flat key columns, in the aggregate's output order.
        group_keys: Vec<String>,
        /// The rendered group expressions, parallel to `group_keys`; empty
        /// means every key is a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        group_exprs: Vec<String>,
        /// Each grouping set as indices into `group_keys`.
        groupings: Vec<Vec<usize>>,
        /// The summed column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_column: Option<String>,
        /// A rendered value expression; mutually exclusive with
        /// `value_column`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_expr: Option<String>,
        /// A `COUNT(column)` column.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count_column: Option<String>,
        /// The shared aggregate `FILTER (WHERE ...)` predicate.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        aggregate_filter: Option<String>,
        /// Whether the MV also carries `avg_v`.
        #[serde(default)]
        average: bool,
        /// An optional filter the contributing rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// Materialized `GROUPING(key)` columns: the flat key index and the
        /// output column name.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        grouping_columns: Vec<GroupingColumn>,
        /// A general aggregate list (any mix of the supported functions);
        /// empty keeps the incremental SUM/COUNT/AVG layout.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        aggregates: Vec<MultiAggSpec>,
        /// An optional `HAVING` predicate over the MV columns.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<String>,
    },
    /// A projection (and optional filter) of one source.
    Row {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The projected source columns; empty means all of them.
        #[serde(default)]
        output_columns: Vec<String>,
        /// The rendered projection expressions, parallel to `output_columns`;
        /// empty means every column is projected as a plain column.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_exprs: Vec<String>,
        /// An optional filter the source rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        /// The scalar subquery inputs of the filter, when it has any; their
        /// tables are watched alongside the source.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scalar: Option<RowScalarSpec>,
    },
    /// Fan-out: unnest one list column (or list-returning scalar UDF call)
    /// of a keyed source into one MV row per element. The MV identity is the
    /// parent primary key plus the element position
    /// ([`IVM_FANOUT_POS_COLUMN`]); a refresh diffs each changed parent's
    /// new element list against the children it already holds.
    FanOut {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The parent (source) columns the MV carries beyond the primary
        /// key, in output order.
        #[serde(default)]
        payload_columns: Vec<String>,
        /// Every field of the unnested element struct, in order.
        element_fields: Vec<FanOutFieldSpec>,
        /// The scalar UDF producing the list, when the unnest reads a call
        /// (`mirror_file_ops(file_ops)`); `None` when it reads the list
        /// column directly.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        udf: Option<String>,
        /// The single parent column the unnest reads: the UDF's argument
        /// column, or the list column itself.
        source_column: String,
        /// An optional filter the parent rows must satisfy to contribute
        /// elements.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    /// `UNION ALL` of several sources with the same schema.
    UnionAll {
        /// The view id.
        view_id: String,
        /// The sources, in output order.
        sources: Vec<UnionSourceSpec>,
        /// The materialized view table id.
        mv_table_id: String,
        /// The branch-index column name.  A nested union carries its inner
        /// branch index as a data column, so every union names its own marker
        /// and the two levels cannot collide.
        #[serde(default = "default_union_source_column")]
        source_column: String,
    },
    /// `UNION` (distinct) of several sources with the same schema: every
    /// distinct row with its occurrence count.
    ///
    /// The materialized view keeps one row per distinct value together with
    /// the number of contributing source rows; a refresh adjusts the count by
    /// the signed delta and drops the row when the count reaches zero.
    UnionDistinct {
        /// The view id.
        view_id: String,
        /// The sources, in output order.
        sources: Vec<UnionSourceSpec>,
        /// The materialized view table id.
        mv_table_id: String,
    },
    /// The top `limit` rows of every group, ordered by `order_keys`.
    TopK {
        /// The view id.
        view_id: String,
        /// The source table id.
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The group (`PARTITION BY`) columns.
        group_keys: Vec<String>,
        /// The `ORDER BY` columns.
        order_keys: Vec<String>,
        /// The rendered `ORDER BY` items (e.g. `v desc`), when they differ
        /// from the plain ascending `order_keys`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        order_by: Vec<String>,
        /// The projected source columns; empty means all of them.
        #[serde(default)]
        output_columns: Vec<String>,
        /// The rendered projection expressions, parallel to `output_columns`
        /// (empty means every column is projected unchanged).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_exprs: Vec<String>,
        /// How many rows to keep per group.
        limit: i64,
        /// How many rows to skip before keeping them (a `LIMIT ... OFFSET`).
        #[serde(default)]
        offset: i64,
        /// An optional filter applied before ranking.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    /// Several window clauses (the chained `WindowAggr` nodes of one
    /// statement) over one source: every clause's window columns keyed by the
    /// source primary keys, with each clause's partition keys materialized as
    /// value columns.
    MultiWindow {
        /// The view id.
        view_id: String,
        /// The source table id (keyed).
        source_table_id: String,
        /// The materialized view table id.
        mv_table_id: String,
        /// The window clauses, in select-list order.
        windows: Vec<WindowGroupSpec>,
        /// Input columns the step also carries (a derived multi-window step a
        /// consumer reads); empty for a view over the user's source.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        payload_columns: Vec<String>,
        /// An optional filter applied before windowing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    /// A statement the incremental analyzer does not maintain: every refresh
    /// recomputes it in full (Tier-2) against the current source state.  The
    /// view has no state tables and its definition identity is the statement.
    Fallback {
        /// The view id.
        view_id: String,
        /// The `SELECT` that produces the MV rows, exactly as written.
        statement: String,
        /// The source table ids the statement reads.
        tables: Vec<String>,
        /// Why the incremental analyzer rejected the shape, for the metadata.
        /// It is not part of the definition identity.
        reason: String,
        /// The partition scope a refresh can recompute on its own, when the
        /// statement is partition local.  Derived metadata: it is not part of
        /// the definition identity.
        partition_scope: Option<PartitionScope>,
        /// The materialized view table id.
        mv_table_id: String,
    },
    /// A keyed LakeSoul source joined to an external right side: `fact LEFT
    /// JOIN external_dim`, where the right side is a foreign/external-file
    /// table with no LakeSoul metadata, no partition versions and no
    /// changelog.
    ///
    /// The view refreshes only when its keyed left source changes; each
    /// refresh reads the external table's current content for the affected
    /// join keys.  A change in the external content does not retract or
    /// update existing output rows; a rebuild re-reads it.  When the external
    /// source declares a unique key equal to the join keys, the output is
    /// keyed by the left row alone; otherwise the MV materializes a per-match
    /// row identity column and the target's primary key must include it.
    ExternalJoin {
        /// The view id.
        view_id: String,
        /// The keyed left source table id (the fact side).
        left_table_id: String,
        /// The external right side.
        external: ExternalSourceSpec,
        /// The materialized view table id, keyed by the left primary keys.
        output_table_id: String,
        /// The left equi-join keys; the output key columns.
        join_keys: Vec<String>,
        /// The external equi-join keys, parallel to `join_keys`; empty means
        /// the keys share their names with the left side.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        right_keys: Vec<String>,
        /// The rendered key expressions, aligned with `join_keys`; an empty
        /// entry means that key is a plain column of that side.
        #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
        key_exprs: JoinKeyExprs,
        /// The output columns; each carries the payload of one side.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        output_columns: Vec<JoinOutputColumn>,
        /// An optional filter the contributing left rows must satisfy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        left_filter: Option<String>,
        /// An optional filter the referenced external rows must satisfy; a
        /// left row whose match is filtered out keeps NULLs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        right_filter: Option<String>,
        /// Whether the external source's declared unique key equals the join
        /// keys, so the output is keyed by the left row alone.
        #[serde(default)]
        unique: bool,
    },
    /// A projection sink from an internal maintenance state to a user target
    /// table.  The source is the keyed maintenance MV; the sink writes the
    /// user target by the target primary key.
    Sink {
        /// The user view id (the target table id).
        view_id: String,
        /// The maintenance state MV.
        source_table_id: String,
        /// The user target table id.
        mv_table_id: String,
        /// The target output columns, in target schema order.
        #[serde(default)]
        columns: Vec<SinkColumn>,
        /// The target primary keys, so a key change rebuilds the target.
        #[serde(default)]
        primary_keys: Vec<String>,
        /// The target range partition columns, so a partition-layout change
        /// rebuilds the target.
        #[serde(default)]
        range_partition_columns: Vec<String>,
        /// The definition identity of the source maintenance view, so a
        /// changed source shape rebuilds the target.
        #[serde(default)]
        source_definition: String,
        /// The source view generation the sink last consumed.  A rebuild of
        /// the maintenance state increments it and forces a target rebuild.
        #[serde(default)]
        source_generation: i64,
    },
}

fn default_union_source_column() -> String {
    IVM_SOURCE_COLUMN.to_string()
}

/// One output column of a [`ViewSpec::Sink`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkColumn {
    /// The target column name.
    pub name: String,
    /// The maintenance-state output column carrying the value; empty when it
    /// has the target name.  A Flink `INSERT INTO` maps the select list by
    /// position, so the names may differ.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    /// A rendered expression over the source schema that computes the target
    /// value.  Present when a final projection was folded into the sink, so
    /// the maintenance state does not keep a separate copy of the row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    /// The encoded arrow data type.
    pub result: String,
    /// Whether the target column is nullable.
    pub nullable: bool,
}

impl SinkColumn {
    /// The maintenance-state column this target column reads.
    pub fn source(&self) -> &str {
        if self.source.is_empty() {
            &self.name
        } else {
            &self.source
        }
    }
}

impl ViewSpec {
    /// The view id this spec is registered under.
    pub fn view_id(&self) -> &str {
        match self {
            ViewSpec::SumCount { view_id, .. }
            | ViewSpec::Variance { view_id, .. }
            | ViewSpec::Median { view_id, .. }
            | ViewSpec::BoolAgg { view_id, .. }
            | ViewSpec::ApproxDistinct { view_id, .. }
            | ViewSpec::ApproxPercentile { view_id, .. }
            | ViewSpec::ComputedAgg { view_id, .. }
            | ViewSpec::StringAgg { view_id, .. }
            | ViewSpec::ArrayAgg { view_id, .. }
            | ViewSpec::Join { view_id, .. }
            | ViewSpec::MultiJoin { view_id, .. }
            | ViewSpec::MultiAgg { view_id, .. }
            | ViewSpec::LookupJoin { view_id, .. }
            | ViewSpec::MultiLookupJoin { view_id, .. }
            | ViewSpec::ExternalJoin { view_id, .. }
            | ViewSpec::LeftJoin { view_id, .. }
            | ViewSpec::FullJoin { view_id, .. }
            | ViewSpec::CrossJoin { view_id, .. }
            | ViewSpec::MinMax { view_id, .. }
            | ViewSpec::DistinctAgg { view_id, .. }
            | ViewSpec::Window { view_id, .. }
            | ViewSpec::FanOut { view_id, .. }
            | ViewSpec::SemiAnti { view_id, .. }
            | ViewSpec::LeftAggregate { view_id, .. }
            | ViewSpec::LookupChain { view_id, .. }
            | ViewSpec::GroupingSets { view_id, .. }
            | ViewSpec::Row { view_id, .. }
            | ViewSpec::UnionAll { view_id, .. }
            | ViewSpec::UnionDistinct { view_id, .. }
            | ViewSpec::MultiWindow { view_id, .. }
            | ViewSpec::TopK { view_id, .. }
            | ViewSpec::Fallback { view_id, .. }
            | ViewSpec::Sink { view_id, .. } => view_id,
        }
    }

    /// The materialized-view table id this spec maintains.
    pub fn mv_table_id(&self) -> &str {
        match self {
            ViewSpec::SumCount { mv_table_id, .. }
            | ViewSpec::Variance { mv_table_id, .. }
            | ViewSpec::Median { mv_table_id, .. }
            | ViewSpec::BoolAgg { mv_table_id, .. }
            | ViewSpec::ApproxDistinct { mv_table_id, .. }
            | ViewSpec::ApproxPercentile { mv_table_id, .. }
            | ViewSpec::ComputedAgg { mv_table_id, .. }
            | ViewSpec::StringAgg { mv_table_id, .. }
            | ViewSpec::ArrayAgg { mv_table_id, .. }
            | ViewSpec::MultiJoin { mv_table_id, .. }
            | ViewSpec::MultiAgg { mv_table_id, .. }
            | ViewSpec::MultiLookupJoin { mv_table_id, .. }
            | ViewSpec::MinMax { mv_table_id, .. }
            | ViewSpec::DistinctAgg { mv_table_id, .. }
            | ViewSpec::Window { mv_table_id, .. }
            | ViewSpec::SemiAnti { mv_table_id, .. }
            | ViewSpec::LeftAggregate { mv_table_id, .. }
            | ViewSpec::LookupChain { mv_table_id, .. }
            | ViewSpec::GroupingSets { mv_table_id, .. }
            | ViewSpec::Row { mv_table_id, .. }
            | ViewSpec::FanOut { mv_table_id, .. }
            | ViewSpec::UnionAll { mv_table_id, .. }
            | ViewSpec::UnionDistinct { mv_table_id, .. }
            | ViewSpec::MultiWindow { mv_table_id, .. }
            | ViewSpec::TopK { mv_table_id, .. }
            | ViewSpec::Fallback { mv_table_id, .. }
            | ViewSpec::Sink { mv_table_id, .. } => mv_table_id,
            ViewSpec::Join {
                output_table_id, ..
            }
            | ViewSpec::LookupJoin {
                output_table_id, ..
            }
            | ViewSpec::ExternalJoin {
                output_table_id, ..
            }
            | ViewSpec::LeftJoin {
                output_table_id, ..
            }
            | ViewSpec::FullJoin {
                output_table_id, ..
            }
            | ViewSpec::CrossJoin {
                output_table_id, ..
            } => output_table_id,
        }
    }

    /// The source table ids the view reads, for refreshing cascading views in
    /// dependency order.
    pub fn source_table_ids(&self) -> Vec<String> {
        let mut ids = Vec::new();
        match self {
            ViewSpec::SumCount {
                source_table_id, ..
            }
            | ViewSpec::Variance {
                source_table_id, ..
            }
            | ViewSpec::Median {
                source_table_id, ..
            }
            | ViewSpec::BoolAgg {
                source_table_id, ..
            }
            | ViewSpec::ApproxDistinct {
                source_table_id, ..
            }
            | ViewSpec::ApproxPercentile {
                source_table_id, ..
            }
            | ViewSpec::ComputedAgg {
                source_table_id, ..
            }
            | ViewSpec::StringAgg {
                source_table_id, ..
            }
            | ViewSpec::ArrayAgg {
                source_table_id, ..
            }
            | ViewSpec::MinMax {
                source_table_id, ..
            }
            | ViewSpec::DistinctAgg {
                source_table_id, ..
            }
            | ViewSpec::Window {
                source_table_id, ..
            }
            | ViewSpec::MultiWindow {
                source_table_id, ..
            }
            | ViewSpec::TopK {
                source_table_id, ..
            }
            | ViewSpec::GroupingSets {
                source_table_id, ..
            }
            | ViewSpec::Row {
                source_table_id, ..
            }
            | ViewSpec::FanOut {
                source_table_id, ..
            }
            | ViewSpec::Sink {
                source_table_id, ..
            } => {
                ids.push(source_table_id.clone());
            }
            ViewSpec::MultiAgg {
                source_table_id,
                having_lookup,
                ..
            } => {
                ids.push(source_table_id.clone());
                if let Some(lookup) = having_lookup {
                    ids.push(lookup.table_id.clone());
                }
            }
            ViewSpec::Fallback { tables, .. } => {
                ids.extend(tables.iter().cloned());
            }
            ViewSpec::ExternalJoin {
                left_table_id,
                external,
                ..
            } => {
                ids.push(left_table_id.clone());
                ids.push(external.table_id());
            }
            ViewSpec::MultiLookupJoin {
                left_table_id,
                rights,
                ..
            } => {
                ids.push(left_table_id.clone());
                ids.extend(rights.iter().map(|right| right.table_id.clone()));
            }
            ViewSpec::Join {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::LookupJoin {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::LeftJoin {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::FullJoin {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::CrossJoin {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::SemiAnti {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::LeftAggregate {
                left_table_id,
                right_table_id,
                ..
            } => {
                ids.push(left_table_id.clone());
                ids.push(right_table_id.clone());
            }
            ViewSpec::MultiJoin { sources, .. } => {
                ids.extend(sources.iter().map(|source| source.table_id.clone()));
            }
            ViewSpec::UnionAll { sources, .. }
            | ViewSpec::UnionDistinct { sources, .. } => {
                ids.extend(sources.iter().map(|source| source.table_id.clone()));
            }
            ViewSpec::LookupChain { sources, .. } => {
                ids.extend(sources.iter().map(|source| source.table_id.clone()));
            }
        }
        ids
    }

    /// The external (non-LakeSoul) sources a view reads, for inventories and
    /// executor guards.
    pub fn external_sources(&self) -> Vec<&ExternalSourceSpec> {
        match self {
            ViewSpec::ExternalJoin { external, .. } => vec![external],
            _ => Vec::new(),
        }
    }

    /// Patch the identity of a derived spec: the analysis of a derived source
    /// uses placeholder ids (the derived MV table does not exist yet), and the
    /// executor sets the real view and MV table ids once it created the
    /// table.
    pub(crate) fn set_derived_identity(
        &mut self,
        view_id: &str,
        mv_table_id: &str,
    ) -> Result<()> {
        match self {
            ViewSpec::Join {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::LookupJoin {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::ExternalJoin {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::LeftJoin {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::FullJoin {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::CrossJoin {
                view_id: id,
                output_table_id: mv,
                ..
            }
            | ViewSpec::MultiJoin {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::MultiLookupJoin {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::SumCount {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::MultiAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::MinMax {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::DistinctAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Window {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::MultiWindow {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::UnionAll {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::UnionDistinct {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::LookupChain {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::SemiAnti {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::TopK {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Row {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Variance {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Median {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::BoolAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::ApproxDistinct {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::ApproxPercentile {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::ComputedAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::StringAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::ArrayAgg {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::LeftAggregate {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::GroupingSets {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Fallback {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::Sink {
                view_id: id,
                mv_table_id: mv,
                ..
            }
            | ViewSpec::FanOut {
                view_id: id,
                mv_table_id: mv,
                ..
            } => {
                *id = view_id.to_string();
                *mv = mv_table_id.to_string();
                Ok(())
            }
        }
    }

    /// Mark a derived outer-join step to materialize the non-null row
    /// identity column ([`IVM_PAIR_IDENTITY_COLUMN`]), so a consumer can read
    /// the step's MV as a keyed source.  Other kinds are left untouched.
    pub(crate) fn set_derived_identity_column(&mut self) -> Result<()> {
        match self {
            ViewSpec::LeftJoin {
                identity_column, ..
            }
            | ViewSpec::FullJoin {
                identity_column, ..
            } => *identity_column = true,
            _ => {}
        }
        Ok(())
    }

    /// Patch the state table id of a derived spec whose value-count view
    /// needs one (`MIN`/`MAX` and the `DISTINCT` aggregates).
    pub(crate) fn set_derived_state_table(&mut self, state_table_id: &str) -> Result<()> {
        match self {
            ViewSpec::MinMax {
                state_table_id: state,
                ..
            }
            | ViewSpec::DistinctAgg {
                state_table_id: state,
                ..
            } => {
                *state = state_table_id.to_string();
                Ok(())
            }
            ViewSpec::Join {
                state_table_id: state,
                ..
            }
            | ViewSpec::LookupJoin {
                state_table_id: state,
                ..
            }
            | ViewSpec::MultiAgg {
                state_table_id: state,
                ..
            } => {
                *state = Some(state_table_id.to_string());
                Ok(())
            }
            other => Err(report!(
                "a derived {} view does not use a state table",
                other.kind()
            )),
        }
    }

    /// A stable label for the view kind, used by the metrics.
    pub fn kind(&self) -> &'static str {
        match self {
            ViewSpec::SumCount { .. } => "sum_count",
            ViewSpec::Variance { .. } => "variance",
            ViewSpec::Median { .. } => "median",
            ViewSpec::BoolAgg { .. } => "bool_agg",
            ViewSpec::ApproxDistinct { .. } => "approx_distinct",
            ViewSpec::ApproxPercentile { .. } => "approx_percentile",
            ViewSpec::ComputedAgg { .. } => "computed_agg",
            ViewSpec::StringAgg { .. } => "string_agg",
            ViewSpec::ArrayAgg { .. } => "array_agg",
            ViewSpec::Join { .. } => "join",
            ViewSpec::MultiJoin { .. } => "multi_join",
            ViewSpec::MultiAgg { .. } => "multi_agg",
            ViewSpec::LookupJoin { .. } => "lookup_join",
            ViewSpec::MultiLookupJoin { .. } => "multi_lookup_join",
            ViewSpec::ExternalJoin { .. } => "external_join",
            ViewSpec::LeftJoin { .. } => "left_join",
            ViewSpec::FullJoin { .. } => "full_join",
            ViewSpec::CrossJoin { .. } => "cross_join",
            ViewSpec::MinMax { .. } => "min_max",
            ViewSpec::DistinctAgg { .. } => "distinct_agg",
            ViewSpec::Window { .. } => "window",
            ViewSpec::SemiAnti { .. } => "semi_anti",
            ViewSpec::LeftAggregate { .. } => "left_aggregate",
            ViewSpec::LookupChain { .. } => "lookup_chain",
            ViewSpec::GroupingSets { .. } => "grouping_sets",
            ViewSpec::Row { .. } => "row",
            ViewSpec::FanOut { .. } => "fan_out",
            ViewSpec::UnionAll { .. } => "union_all",
            ViewSpec::UnionDistinct { .. } => "union_distinct",
            ViewSpec::TopK { .. } => "top_k",
            ViewSpec::MultiWindow { .. } => "multi_window",
            ViewSpec::Fallback { .. } => "fallback",
            ViewSpec::Sink { .. } => "sink",
        }
    }
}

/// One right source of a [`ViewSpec::MultiLookupJoin`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiLookupRight {
    /// The right table id; its primary key must equal `join_keys`.
    pub table_id: String,
    /// An optional filter the right rows must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// One materialized column of a [`ViewSpec::MultiLookupJoin`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiLookupColumn {
    /// Source index: 0 is the left, `i + 1` is `rights[i]`.
    pub source: usize,
    /// The source column.
    pub column: String,
    /// The MV column name.
    pub name: String,
}

/// One source of a [`ViewSpec::LookupChain`] (index 0 is the base).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupChainSource {
    /// The table id.
    pub table_id: String,
    /// An optional filter this source's rows must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// One `[LEFT] JOIN` step of a [`ViewSpec::LookupChain`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupChainStep {
    /// The joined source index (1-based into the sources).
    pub source: usize,
    /// `true` for a LEFT join (the row keeps NULL payloads when unmatched).
    pub left: bool,
    /// The base columns the step joins on.
    pub keys: Vec<String>,
    /// The joined source's key columns aligned with [`Self::keys`].
    pub right_keys: Vec<String>,
    /// The source index of each key (0 is the base); empty means every key
    /// comes from the base.  A key may reference any earlier source.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key_sources: Vec<usize>,
    /// The rendered key expressions, aligned with `keys`; an empty entry
    /// means that key is a plain column of its source.
    #[serde(default, skip_serializing_if = "JoinKeyExprs::is_empty")]
    pub key_exprs: JoinKeyExprs,
    /// `true` when the joined source's primary key is exactly `right_keys`,
    /// so one row matches at most one chain row (a 1:1 lookup).  `false` for
    /// a 1:N lookup, which materializes the matched row's identity.
    #[serde(default = "lookup_chain_step_unique_default")]
    pub unique: bool,
}

/// `LookupChainStep::unique` defaults to `true`, so specs written before 1:N
/// steps existed keep their 1:1 meaning.
fn lookup_chain_step_unique_default() -> bool {
    true
}

/// One materialized column of a [`ViewSpec::LookupChain`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupChainColumn {
    /// The source index (0 is the base).
    pub source: usize,
    /// The source column.
    pub column: String,
    /// The MV column name.
    pub name: String,
}

/// A typed view reconstructed from a persisted [`ViewSpec`].
enum SpecView {
    SumCount(SumCountView),
    Variance(VarianceView),
    Median(MedianView),
    BoolAgg(BoolAggView),
    ApproxDistinct(ApproxDistinctView),
    ApproxPercentile(ApproxPercentileView),
    ComputedAgg(ComputedAggView),
    StringAgg(StringAggView),
    ArrayAgg(ArrayAggView),
    Join(JoinView),
    MultiJoin(MultiJoinView),
    MultiAgg(MultiAggView),
    LookupJoin(LookupJoinView),
    MultiLookupJoin(MultiLookupJoinView),
    ExternalJoin(ExternalJoinView),
    LeftJoin(LeftJoinView),
    FullJoin(FullJoinView),
    CrossJoin(CrossJoinView),
    MinMax(MinMaxView),
    DistinctAgg(DistinctAggView),
    Window(WindowView),
    SemiAnti(SemiAntiView),
    LeftAggregate(LeftAggregateView),
    LookupChain(LookupChainView),
    GroupingSets(GroupingSetsView),
    Row(RowView),
    FanOut(FanOutView),
    UnionAll(UnionAllView),
    UnionDistinct(UnionDistinctView),
    TopK(TopKView),
    MultiWindow(MultiWindowView),
    Fallback(FallbackView),
    Sink(SinkView),
}

/// The extra source a `HAVING` subquery reads: its rows are aggregated and
/// joined into the affected groups before the predicate is evaluated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HavingLookupSpec {
    /// The lookup source table id.
    pub table_id: String,
    /// The rendered aggregate over the lookup rows (for example `max("v")`).
    pub aggregate: String,
    /// The group keys joined to the lookup keys; empty means the aggregate is
    /// global and joined with a cross join.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub join_keys: Vec<String>,
    /// The lookup keys, aligned with `join_keys` (empty means the same names).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub right_keys: Vec<String>,
    /// The name the joined lookup value carries in the recompute SQL; the
    /// rendered `having` references it.
    pub column: String,
    /// Whether the HAVING predicate's passing set shrinks as the lookup
    /// value grows (every comparison against the lookup column is
    /// monotonic in the same direction).  Lets a global lookup change that
    /// only raises the bar skip the full source re-evaluation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub decreasing: bool,
    /// An optional filter the lookup rows must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// One computed output of a [`ViewSpec::LeftAggregate`] view:
/// the rendered expression over the scalar subquery value
/// ([`crate::runtime::semi_anti::IVM_RIGHT_AGG_COLUMN`]) and the MV column
/// holding it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeftAggregateOutput {
    /// The rendered expression over the right aggregate column.
    pub call: String,
    /// The MV column holding the value.
    pub column: String,
    /// The encoded result type of the expression.
    pub result: String,
}

/// One aggregate of a [`ViewSpec::MultiAgg`] view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiAggSpec {
    /// The rendered aggregate call over the source columns.
    pub call: String,
    /// The MV column holding the aggregate.
    pub column: String,
    /// The encoded result type of the aggregate.
    pub result: String,
}

/// A portable encoding of the view column types.
///
/// Scalars use their short names.  Nested types recurse through JSON field
/// descriptors (`{"name":…,"nullable":…,"type":…}`), so element and field
/// names survive the round trip exactly: a list carries its element
/// descriptor, a struct an array of descriptors and a map the descriptor of
/// its entries struct.
pub(crate) fn encode_data_type(data_type: &DataType) -> Result<String> {
    Ok(match data_type {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "int8".to_string(),
        DataType::Int16 => "int16".to_string(),
        DataType::Int32 => "int32".to_string(),
        DataType::Int64 => "int64".to_string(),
        DataType::UInt8 => "uint8".to_string(),
        DataType::UInt16 => "uint16".to_string(),
        DataType::UInt32 => "uint32".to_string(),
        DataType::UInt64 => "uint64".to_string(),
        DataType::Float32 => "float32".to_string(),
        DataType::Float64 => "float64".to_string(),
        DataType::Utf8 => "utf8".to_string(),
        DataType::LargeUtf8 => "largeutf8".to_string(),
        DataType::Utf8View => "utf8view".to_string(),
        DataType::Binary => "binary".to_string(),
        DataType::LargeBinary => "largebinary".to_string(),
        DataType::BinaryView => "binaryview".to_string(),
        DataType::Date32 => "date32".to_string(),
        DataType::Date64 => "date64".to_string(),
        DataType::Timestamp(unit, timezone) => format!(
            "timestamp:{}:{}",
            match unit {
                TimeUnit::Second => "s",
                TimeUnit::Millisecond => "ms",
                TimeUnit::Microsecond => "us",
                TimeUnit::Nanosecond => "ns",
            },
            timezone.as_deref().unwrap_or("")
        ),
        DataType::Decimal128(precision, scale) => {
            format!("decimal128:{precision}:{scale}")
        }
        DataType::Decimal256(precision, scale) => {
            format!("decimal256:{precision}:{scale}")
        }
        DataType::List(field) => format!("list:{}", encode_field(field)?),
        DataType::LargeList(field) => format!("large_list:{}", encode_field(field)?),
        DataType::FixedSizeList(field, size) => {
            format!("fixed_list:{size}:{}", encode_field(field)?)
        }
        DataType::Struct(fields) => format!(
            "struct:[{}]",
            fields
                .iter()
                .map(|field| encode_field(field))
                .collect::<Result<Vec<_>>>()?
                .join(",")
        ),
        DataType::Map(field, sorted) => {
            format!(
                "map:{}:{}",
                if *sorted { 1 } else { 0 },
                encode_field(field)?
            )
        }
        other => {
            return Err(crate::sql::unsupported(format!(
                "the view column type {other} is not supported"
            )));
        }
    })
}

/// One field of a nested type as a JSON descriptor: its name, nullability and
/// the recursive type encoding.
fn encode_field(field: &Field) -> Result<String> {
    Ok(serde_json::json!({
        "name": field.name(),
        "nullable": field.is_nullable(),
        "type": encode_data_type(field.data_type())?,
    })
    .to_string())
}

pub(crate) fn decode_data_type(text: &str) -> Result<DataType> {
    Ok(match text {
        "boolean" => DataType::Boolean,
        "int8" => DataType::Int8,
        "int16" => DataType::Int16,
        "int32" => DataType::Int32,
        "int64" => DataType::Int64,
        "uint8" => DataType::UInt8,
        "uint16" => DataType::UInt16,
        "uint32" => DataType::UInt32,
        "uint64" => DataType::UInt64,
        "float32" => DataType::Float32,
        "float64" => DataType::Float64,
        "utf8" => DataType::Utf8,
        "largeutf8" => DataType::LargeUtf8,
        "utf8view" => DataType::Utf8View,
        "binary" => DataType::Binary,
        "largebinary" => DataType::LargeBinary,
        "binaryview" => DataType::BinaryView,
        "date32" => DataType::Date32,
        "date64" => DataType::Date64,
        other => {
            if let Some(rest) = other.strip_prefix("timestamp:") {
                let (unit, timezone) = rest
                    .split_once(':')
                    .ok_or_else(|| report!("invalid view column type {other}"))?;
                let unit = match unit {
                    "s" => TimeUnit::Second,
                    "ms" => TimeUnit::Millisecond,
                    "us" => TimeUnit::Microsecond,
                    "ns" => TimeUnit::Nanosecond,
                    _ => {
                        return Err(report!("invalid view column type {other}"));
                    }
                };
                let timezone = if timezone.is_empty() {
                    None
                } else {
                    Some(Arc::from(timezone))
                };
                DataType::Timestamp(unit, timezone)
            } else if let Some(rest) = other.strip_prefix("decimal128:") {
                let (precision, scale) = rest
                    .split_once(':')
                    .ok_or_else(|| report!("invalid view column type {other}"))?;
                DataType::Decimal128(
                    precision
                        .parse()
                        .map_err(|_| report!("invalid view column type {other}"))?,
                    scale
                        .parse()
                        .map_err(|_| report!("invalid view column type {other}"))?,
                )
            } else if let Some(rest) = other.strip_prefix("decimal256:") {
                let (precision, scale) = rest
                    .split_once(':')
                    .ok_or_else(|| report!("invalid view column type {other}"))?;
                DataType::Decimal256(
                    precision
                        .parse()
                        .map_err(|_| report!("invalid view column type {other}"))?,
                    scale
                        .parse()
                        .map_err(|_| report!("invalid view column type {other}"))?,
                )
            } else if let Some(rest) = other.strip_prefix("list:") {
                DataType::List(Arc::new(decode_field(rest)?))
            } else if let Some(rest) = other.strip_prefix("large_list:") {
                DataType::LargeList(Arc::new(decode_field(rest)?))
            } else if let Some(rest) = other.strip_prefix("fixed_list:") {
                let (size, field) = rest
                    .split_once(':')
                    .ok_or_else(|| report!("invalid view column type {other}"))?;
                DataType::FixedSizeList(
                    Arc::new(decode_field(field)?),
                    size.parse()
                        .map_err(|_| report!("invalid view column type {other}"))?,
                )
            } else if let Some(rest) = other.strip_prefix("struct:") {
                DataType::Struct(decode_fields(rest)?)
            } else if let Some(rest) = other.strip_prefix("map:") {
                let (sorted, entries) = rest
                    .split_once(':')
                    .ok_or_else(|| report!("invalid view column type {other}"))?;
                DataType::Map(Arc::new(decode_field(entries)?), sorted == "1")
            } else {
                return Err(report!("invalid view column type {other}"));
            }
        }
    })
}

/// A struct's field list, decoded from an array of JSON field descriptors.
fn decode_fields(text: &str) -> Result<Fields> {
    let descriptors: Vec<serde_json::Value> = serde_json::from_str(text)
        .map_err(|error| report!("invalid view struct type {text}: {error}"))?;
    let fields = descriptors
        .iter()
        .map(decode_field_value)
        .collect::<Result<Vec<_>>>()?;
    Ok(Fields::from(fields))
}

/// One JSON field descriptor.
fn decode_field(text: &str) -> Result<Field> {
    let descriptor: serde_json::Value = serde_json::from_str(text)
        .map_err(|error| report!("invalid view field {text}: {error}"))?;
    decode_field_value(&descriptor)
}

fn decode_field_value(descriptor: &serde_json::Value) -> Result<Field> {
    let invalid = || report!("invalid view field {descriptor}");
    let name = descriptor
        .get("name")
        .and_then(|name| name.as_str())
        .ok_or_else(invalid)?;
    let nullable = descriptor
        .get("nullable")
        .and_then(|nullable| nullable.as_bool())
        .ok_or_else(invalid)?;
    let data_type = descriptor
        .get("type")
        .and_then(|data_type| data_type.as_str())
        .ok_or_else(invalid)?;
    Ok(Field::new(name, decode_data_type(data_type)?, nullable))
}

/// Accepts either a single `group_key` string or a `group_keys` array when
/// deserializing persisted view specs.
#[derive(Deserialize)]
#[serde(untagged)]
enum GroupKeysRepr {
    One(String),
    Many(Vec<String>),
}

fn de_group_keys<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match Option::<GroupKeysRepr>::deserialize(deserializer)? {
        None => Vec::new(),
        Some(GroupKeysRepr::One(key)) => vec![key],
        Some(GroupKeysRepr::Many(keys)) => keys,
    })
}

/// The variance a [`VarianceView`] maintains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VarianceKind {
    /// `VAR_POP(value)`.
    VarPop,
    /// `VAR_SAMP(value)` (DataFusion's `var`).
    VarSamp,
    /// `STDDEV_POP(value)`.
    StddevPop,
    /// `STDDEV_SAMP(value)` (DataFusion's `stddev`).
    StddevSamp,
}

impl VarianceKind {
    /// The SQL aggregate name, as DataFusion normalizes it.
    pub fn sql_name(self) -> &'static str {
        match self {
            VarianceKind::VarPop => "var_pop",
            VarianceKind::VarSamp => "var",
            VarianceKind::StddevPop => "stddev_pop",
            VarianceKind::StddevSamp => "stddev",
        }
    }

    /// The materialized view column holding the statistic.
    pub fn column_name(self) -> &'static str {
        match self {
            VarianceKind::VarPop | VarianceKind::VarSamp => IVM_VARIANCE_COLUMN,
            VarianceKind::StddevPop | VarianceKind::StddevSamp => IVM_STDDEV_COLUMN,
        }
    }
}

/// A `MEDIAN(value_column)` view over a source table.
///
/// The median is recomputed from the affected groups' current source rows,
/// which keeps the result identical to the native aggregate.
/// The boolean aggregate a [`BoolAggView`] maintains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoolAggKind {
    /// `BOOL_AND(value)`.
    BoolAnd,
    /// `BOOL_OR(value)`.
    BoolOr,
}

impl BoolAggKind {
    /// The SQL function name.
    pub fn sql_name(self) -> &'static str {
        match self {
            BoolAggKind::BoolAnd => "bool_and",
            BoolAggKind::BoolOr => "bool_or",
        }
    }
}

/// The rendered value of an aggregate whose argument is a plain column or a
/// stored expression.
fn aggregate_value_sql(value_column: Option<&str>, value_expr: Option<&str>) -> String {
    match (value_expr, value_column) {
        (Some(expression), _) => expression.to_string(),
        (None, Some(column)) => quote_ident(column),
        (None, None) => String::new(),
    }
}

/// The value type of an aggregate whose argument is a plain column or a
/// stored expression.
fn aggregate_value_type(
    source_schema: &Schema,
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<DataType> {
    match (value_expr, value_column) {
        (Some(expression), _) => Ok(expression_type(source_schema, expression)?.0),
        (None, Some(column)) => field_type(source_schema, column),
        (None, None) => Err(report!("the aggregate has no value")),
    }
}

/// A comparison operator of a [`SemiAntiCondition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompareOp {
    /// `=`
    Eq,
    /// `<>`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
}

/// A materialized `GROUPING(key)` column: the flat key index and the output
/// column name. The value is `0` for the sets that group by the key and `1`
/// for the sets that aggregate it away.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupingColumn {
    /// The index of the key in the flat key list.
    pub key: usize,
    /// The output column name.
    pub name: String,
}

/// The parsed expression, type and nullability of a stored scalar expression
/// over a schema.
fn expression_type_parsed(
    source_schema: &Schema,
    expression: &str,
) -> Result<(Expr, DataType, bool)> {
    let context = refresh_session();
    let df_schema = DFSchema::try_from(source_schema.clone())
        .map_err(|error| report!("invalid source schema: {error}"))?;
    let parsed = context
        .state()
        .create_logical_expr(expression, &df_schema)
        .map_err(|error| report!("invalid expression {expression:?}: {error}"))?;
    let data_type = parsed
        .get_type(&df_schema)
        .map_err(|error| report!("invalid expression {expression:?}: {error}"))?;
    let nullable = parsed
        .nullable(&df_schema)
        .map_err(|error| report!("invalid expression {expression:?}: {error}"))?;
    Ok((parsed, data_type, nullable))
}

/// The type and nullability of a stored scalar expression over a schema.
pub(crate) fn expression_type(
    source_schema: &Schema,
    expression: &str,
) -> Result<(DataType, bool)> {
    let (_, data_type, nullable) = expression_type_parsed(source_schema, expression)?;
    Ok((data_type, nullable))
}

/// The type and nullability of a materialized key or row-projection
/// expression.
///
/// [`expression_type`] reports every scalar function's result as nullable,
/// even a strict one over NOT NULL inputs (`extract(year FROM d)` over a
/// `NOT NULL` date).  A group key becomes a primary key, and a keyed table
/// cannot hold a nullable key column, so tighten the nullability when the
/// expression is provably strict: every referenced column is non-nullable
/// and the tree contains only strict constructs (casts, binary operators,
/// `LIKE`, `BETWEEN`, null-safe comparisons and `date_part`).
pub(crate) fn key_expression_type(
    source_schema: &Schema,
    expression: &str,
) -> Result<(DataType, bool)> {
    let (parsed, data_type, nullable) =
        expression_type_parsed(source_schema, expression)?;
    if !nullable {
        return Ok((data_type, nullable));
    }
    let mut strict = true;
    let _ = parsed.apply(|node| {
        use datafusion::prelude::Expr;
        match node {
            Expr::Column(column) => {
                if !source_schema
                    .field_with_name(&column.name)
                    .is_ok_and(|field| !field.is_nullable())
                {
                    strict = false;
                }
            }
            Expr::Literal(value, _) => {
                if value.is_null() {
                    strict = false;
                }
            }
            Expr::Alias(_)
            | Expr::Cast(_)
            | Expr::BinaryExpr(_)
            | Expr::Like(_)
            | Expr::Negative(_)
            | Expr::Between(_) => {}
            Expr::ScalarFunction(function) => {
                if function.func.name() != "date_part" {
                    strict = false;
                }
            }
            _ => {
                strict = false;
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    Ok((data_type, nullable && !strict))
}

/// The non-nullable group key fields taken from the source schema.
fn key_fields(source_schema: &Schema, group_keys: &[String]) -> Result<Vec<Arc<Field>>> {
    group_keys
        .iter()
        .map(|key| {
            let field = source_schema.field_with_name(key)?;
            // NULL is a regular group value, so keep the source nullability.
            Ok(Arc::new(field.clone()))
        })
        .collect()
}

/// The schema of a `SUM`/`COUNT` materialized view, deriving the key and sum
/// types from the source schema.
/// The materialized key fields of a view: plain source columns or planned
/// group expressions.
fn group_key_fields(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
) -> Result<Vec<arrow_schema::FieldRef>> {
    if group_exprs.is_empty() {
        return key_fields(source_schema, group_keys);
    }
    if group_exprs.len() != group_keys.len() {
        return Err(report!("the group needs one expression per key column"));
    }
    group_keys
        .iter()
        .zip(group_exprs)
        .map(|(key, expression)| {
            // A plain column among computed keys is its own expression.  A
            // computed key may deliberately reuse an input column's name
            // (`CASE ... spec_name ... END AS spec_name`); the expression is
            // evaluated against the input and its result type defines the
            // materialized key.
            if let Ok(field) = source_schema.field_with_name(key)
                && expression == key
            {
                return Ok(Arc::new(field.clone()) as arrow_schema::FieldRef);
            }
            let (data_type, nullable) = key_expression_type(source_schema, expression)?;
            Ok(Arc::new(Field::new(key, data_type, nullable)) as arrow_schema::FieldRef)
        })
        .collect()
}

/// One condition on a range-partition column extracted from a view filter.
#[derive(Debug, Clone)]
enum PartitionCondition {
    In {
        column: String,
        values: std::collections::BTreeSet<String>,
    },
    Cmp {
        column: String,
        op: Operator,
        value: String,
        number: Option<i128>,
    },
}

impl PartitionCondition {
    fn column(&self) -> &str {
        match self {
            Self::In { column, .. } | Self::Cmp { column, .. } => column,
        }
    }

    fn matches(&self, value: &str) -> Option<bool> {
        match self {
            Self::In { values, .. } => Some(values.contains(value)),
            Self::Cmp {
                op,
                value: expected,
                number,
                ..
            } => {
                if let Some(number) = number {
                    let actual = value.parse::<i128>().ok()?;
                    Some(match op {
                        Operator::Gt => actual > *number,
                        Operator::GtEq => actual >= *number,
                        Operator::Lt => actual < *number,
                        Operator::LtEq => actual <= *number,
                        _ => return None,
                    })
                } else {
                    Some(match op {
                        Operator::Gt => value > expected.as_str(),
                        Operator::GtEq => value >= expected.as_str(),
                        Operator::Lt => value < expected.as_str(),
                        Operator::LtEq => value <= expected.as_str(),
                        _ => return None,
                    })
                }
            }
        }
    }
}

/// A conjunction of constant partition conditions from a view filter.
#[derive(Debug, Clone, Default)]
struct PartitionPredicate {
    conditions: Vec<PartitionCondition>,
}

impl PartitionPredicate {
    fn matches(&self, descriptor: &str, columns: &[String]) -> Option<bool> {
        let values = crate::table::parse_partition_values(descriptor, columns)?;
        for condition in &self.conditions {
            let index = columns
                .iter()
                .position(|column| column == condition.column())?;
            let value = values.get(index)?;
            if !condition.matches(value)? {
                return Some(false);
            }
        }
        Some(true)
    }
}

/// The staged-file plan of the refresh currently running on this task.
pub(crate) struct CommitPlanContext {
    metadata: IvmMetadata,
    record: EpochRecord,
    plan: CommitPlan,
    /// The table whose commit completes the refresh.  Every refresh shape
    /// writes its auxiliary state before its output, so a plan that recorded
    /// the target commit describes every write of the window.
    target_table_id: String,
}

tokio::task_local! {
    pub(crate) static COMMIT_PLAN: Arc<Mutex<Option<CommitPlanContext>>>;
}

/// The target table one refresh is maintaining.
///
/// A refresh may write state tables and the target; only commits to the
/// target are checked against other writers and, during a rebuild, published
/// as one atomic partition replacement instead of truncate-then-append.
pub(crate) struct TargetWrite {
    pub(crate) view_id: String,
    pub(crate) target_table_id: String,
    pub(crate) atomic: bool,
    pub(crate) committed: bool,
    /// A recovery replay after a committed MV must recompute state without
    /// publishing the target again.
    pub(crate) skip_target: bool,
    /// Debug-only tracking of the target whose recovery replay owns this
    /// scope, used to catch a commit that escaped the task-local.
    #[cfg(debug_assertions)]
    recovery_target_id: Option<String>,
    pub(crate) internal: bool,
    /// The target partitions this view has published.  A rebuild replaces
    /// these partitions only; partitions owned by another writer are left
    /// untouched.
    pub(crate) owned_partitions: std::collections::HashSet<String>,
    /// The target partition versions captured when the refresh began, used
    /// to reject a concurrent commit in the same partition before publishing.
    pub(crate) begin_partitions: Vec<PartitionInfo>,
    pub(crate) metadata: IvmMetadata,
}

/// Whether this refresh replay must not publish target files.
///
/// Recovery after a committed MV replays the window to rebuild auxiliary
/// state; the target commit is suppressed so output rows are not duplicated.
pub(crate) fn target_writes_suppressed(table_id: &str) -> bool {
    TARGET_WRITE
        .try_with(|context| {
            let guard = context
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.skip_target && guard.target_table_id == table_id
        })
        .unwrap_or(false)
}

#[cfg(debug_assertions)]
fn recovery_targets() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static TARGETS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<String>>,
    > = std::sync::OnceLock::new();
    TARGETS.get_or_init(Default::default)
}

#[cfg(debug_assertions)]
pub(crate) fn register_recovery_target(table_id: &str) {
    recovery_targets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(table_id.to_string());
}

#[cfg(debug_assertions)]
fn unregister_recovery_target(table_id: &str) {
    recovery_targets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(table_id);
}

/// Debug-only: is this table the target of an active recovery replay?
#[cfg(debug_assertions)]
pub(crate) fn recovery_target_active(table_id: &str) -> bool {
    recovery_targets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(table_id)
}

impl Drop for TargetWrite {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        if let Some(table_id) = self.recovery_target_id.take() {
            unregister_recovery_target(&table_id);
        }
    }
}

tokio::task_local! {
    pub(crate) static TARGET_WRITE: Arc<Mutex<TargetWrite>>;
    /// The user-visible target table whose rebuild must replace its files in
    /// one atomic version.  Internal derived/state tables keep the historical
    /// truncate+append path so their incremental consumers see an append
    /// commit (a compaction/update commit is not a changelog event).
    pub(crate) static ATOMIC_TARGET: String;
    /// The external-source resolver the running statement carries.  Set by
    /// the SQL executor around its own execution, so the refresh/rebuild
    /// calls it makes resolve external sources through the statement's
    /// resolver instead of the process-wide config; an embedder that installs
    /// the resolver process-wide does not need the override.
    pub(crate) static EXECUTOR_EXTERNAL_SOURCE: Arc<dyn ExternalSourceResolver>;
}

impl TargetWrite {
    /// Capture the target partitions this view owns and reject data commits
    /// written by another engine in them.  Compaction commits are allowed:
    /// they only rewrite files the IVM already owns.
    pub(crate) async fn begin(
        client: &MetaDataClient,
        metadata: &IvmMetadata,
        view_id: &str,
        target_table_id: &str,
        atomic: bool,
    ) -> Result<Self> {
        let internal = client
            .get_table_info_by_table_id(target_table_id)
            .await?
            .and_then(|info| {
                serde_json::from_str::<serde_json::Value>(&info.properties).ok()
            })
            .and_then(|properties| {
                properties
                    .get("lakesoul.ivm.internal")
                    .and_then(|value| value.as_str())
                    .map(|value| value.eq_ignore_ascii_case("true"))
            })
            .unwrap_or(false);
        let owned_partitions = if internal {
            std::collections::HashSet::new()
        } else {
            metadata.view_partitions(view_id).await?
        };
        let current =
            crate::table::latest_partition_info(client, target_table_id).await?;
        let begin_partitions = if internal {
            current
        } else {
            current
                .into_iter()
                .filter(|partition| owned_partitions.contains(&partition.partition_desc))
                .collect::<Vec<_>>()
        };
        if !internal && !begin_partitions.is_empty() {
            Self::check_external_commits(
                client,
                metadata,
                view_id,
                target_table_id,
                &begin_partitions,
            )
            .await?;
        }
        Ok(Self {
            view_id: view_id.to_string(),
            target_table_id: target_table_id.to_string(),
            atomic,
            committed: false,
            skip_target: false,
            #[cfg(debug_assertions)]
            recovery_target_id: None,
            internal,
            owned_partitions,
            begin_partitions,
            metadata: metadata.clone(),
        })
    }

    /// Reject a data commit in `partitions` that this view did not write.
    /// Compaction commits are allowed: they only rewrite files the IVM owns.
    pub(crate) async fn check_external_commits(
        client: &MetaDataClient,
        metadata: &IvmMetadata,
        view_id: &str,
        target_table_id: &str,
        partitions: &[PartitionInfo],
    ) -> Result<()> {
        let own = metadata.view_commit_ids(view_id).await?;
        for partition in partitions {
            for id in &partition.snapshot {
                let commit_id = uuid::Uuid::from_u64_pair(id.high, id.low).to_string();
                if own.contains(&commit_id) {
                    continue;
                }
                let info = client
                    .get_single_data_commit_info(
                        target_table_id,
                        &partition.partition_desc,
                        &commit_id,
                    )
                    .await?;
                let compaction = info.as_ref().is_some_and(|info| {
                    info.commit_op
                        == lakesoul_metadata_proto::entity::CommitOp::CompactionCommit
                            as i32
                });
                if !compaction {
                    return Err(report!(
                        "target table {target_table_id} partition {} contains \
                         commit {commit_id} that was not written by this IVM view; \
                         stop the other writer or run a batch overwrite before \
                         refreshing",
                        partition.partition_desc
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The IVM runtime: a metadata client plus the `ivm` schema access layer.
pub struct IvmRuntime {
    client: MetaDataClient,
    metadata: IvmMetadata,
    /// Estimated live row count per view, used by the cost-based refresh
    /// fallback.  Updated on bootstrap, rebuild and incremental refreshes of
    /// unique-key chains; unknown after a process restart until the next
    /// rebuild/bootstrap.
    view_rows: Mutex<HashMap<String, u64>>,
    /// Right-key existence shared by the plain SEMI/ANTI views of one right
    /// window.  The key is `(right table, right join keys)`, and the value is
    /// the set of encoded keys already probed plus the subset that exists.
    /// It is deliberately scoped to one source window: a right change starts
    /// a new window and invalidates every previous answer.
    semi_anti_right_keys: Mutex<SemiAntiRightKeyCache>,
    /// Partition-version snapshots of mirror pairs (join pair index / output
    /// state vs. their output MV) that were already verified in sync.  A
    /// steady-state refresh usually appends the same epoch to both tables, so
    /// checking the cheap metadata versions avoids a full scan of both tables
    /// just to compare their maximum epoch.
    mirror_sync: Mutex<HashMap<(String, String), MirrorSyncEntry>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MirrorSyncEntry {
    output_versions: Vec<PartitionVersion>,
    mirror_versions: Vec<PartitionVersion>,
}

/// The shared right-key answers of one source window.
#[derive(Default)]
pub(crate) struct SemiAntiRightKeyCache {
    window: String,
    tables: HashMap<String, SemiAntiRightKeySet>,
}

/// The encoded keys a plain SEMI/ANTI view already asked the right side for.
#[derive(Default)]
pub(crate) struct SemiAntiRightKeySet {
    probed: HashSet<Vec<u8>>,
    present: HashSet<Vec<u8>>,
}

impl SemiAntiRightKeyCache {
    /// Start a new window, dropping answers from the previous one.
    pub(crate) fn begin_window(&mut self, window: &str) {
        if self.window != window {
            self.window = window.to_string();
            self.tables.clear();
        }
    }

    /// The keys known present and the keys that still need a probe.
    pub(crate) fn lookup(
        &mut self,
        table: &str,
        requested: &HashSet<Vec<u8>>,
    ) -> (HashSet<Vec<u8>>, HashSet<Vec<u8>>) {
        let entry = self.tables.entry(table.to_string()).or_default();
        let present = requested
            .intersection(&entry.present)
            .cloned()
            .collect::<HashSet<_>>();
        let unknown = requested
            .difference(&entry.probed)
            .cloned()
            .collect::<HashSet<_>>();
        (present, unknown)
    }

    /// Record one probe of `unknown` that found `present`.
    pub(crate) fn record(
        &mut self,
        table: &str,
        unknown: &HashSet<Vec<u8>>,
        present: &HashSet<Vec<u8>>,
    ) {
        let entry = self.tables.entry(table.to_string()).or_default();
        entry.probed.extend(unknown.iter().cloned());
        entry.present.extend(present.iter().cloned());
    }
}

/// The attachment a refresh failure carries when a source partition was
/// dropped: the incremental window cannot retract the rows it contributed.
/// The executor removes the view rows that belong to the partition when the
/// view's keys carry its columns
/// ([`IvmRuntime::cleanup_dropped_partitions`]), and rebuilds from the current
/// source state otherwise.
#[derive(Debug, Clone)]
pub(crate) struct PartitionDropped {
    /// The table whose partitions were dropped.
    pub(crate) source_table_id: String,
    /// The dropped partitions: `(partition_desc, to_version, to_timestamp)`,
    /// in changelog order. The cursor is advanced to the deletion's version so
    /// the partition is not reported again.
    pub(crate) partitions: Vec<(String, i64, i64)>,
}

/// The attachment a refresh failure carries when the incremental path cannot
/// continue (a source window that needs a snapshot, a cursor window that no
/// longer aligns with the committed history): the caller rebuilds.
#[derive(Debug)]
pub(crate) struct RebuildRequired;

impl std::fmt::Display for RebuildRequired {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a window that requires a rebuild")
    }
}

impl std::fmt::Display for PartitionDropped {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a dropped source partition")
    }
}

/// The changelog window of every partition of one source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SourceWindow {
    pub(crate) added_files: Vec<PartitionFiles>,
    pub(crate) cursors: Vec<Cursor>,
    /// `(source_table_id, partition_desc, from_version, to_version)` of every
    /// consumed partition; this is the window identity the epoch is keyed by.
    pub(crate) identity: Vec<(String, String, i64, i64)>,
    /// `partition_desc -> last consumed version before this window`, for every
    /// partition with a cursor (`None` = the partition is first consumed by
    /// this window). Used to read the before state per partition without a
    /// timestamp-based boundary lookup.
    pub(crate) before_versions: HashMap<String, Option<i64>>,
    /// True when the window was reconstructed from a pending epoch.  Such a
    /// window must not advance cursors before the epoch is marked.
    #[serde(skip, default)]
    pub(crate) barrier: bool,
}

/// The full current state of one source, as read by a rebuild.
struct SourceBaseline {
    groups: Vec<PartitionFiles>,
    cursors: Vec<Cursor>,
    to_versions: Vec<SourceVersionRange>,
}

/// The metadata half of [`SourceBaseline`]: current partition files, cursors
/// and versions, without reading the data.  Rebuild paths that read the base
/// bucket by bucket use it to avoid materializing the whole source once more.
struct SourceBaselineMeta {
    groups: Vec<PartitionFiles>,
    cursors: Vec<Cursor>,
    to_versions: Vec<SourceVersionRange>,
}

/// A weight alias that cannot collide with a source column, so a source
/// column literally named `w` does not make a signed contribution ambiguous.
pub(crate) fn unique_weight_alias(schema: &Schema) -> String {
    let mut alias = "__ivm_w".to_string();
    let mut suffix = 0usize;
    while schema.field_with_name(&alias).is_ok() {
        suffix += 1;
        alias = format!("__ivm_w_{suffix}");
    }
    alias
}

/// One signed source delta: the changed rows' old and new images under the
/// subquery filter, each carrying `weight_column` -1 (old) or +1 (new).
pub(super) struct SignedSourceDelta {
    pub(super) frame: DataFrame,
    pub(super) weight_column: String,
}

/// Build the signed before/after contribution of a source window for an
/// additive aggregate.  Shared by row scalar filters and global HAVING
/// lookups so both maintain the same before-image and weight invariants.
pub(super) async fn signed_source_delta(
    runtime: &IvmRuntime,
    context: &SessionContext,
    table: &IvmTable,
    window: &SourceWindow,
    filter: Option<&str>,
) -> Result<SignedSourceDelta> {
    let raw = runtime.groups_table_frame(context, table, window.added_files.clone())?;
    let columns = table
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
        .collect::<Vec<_>>();
    let new_rows = filter_deletes(raw.clone(), change_column(table))?;
    let new_rows = project_frame(new_rows, &columns)?;
    let old_rows = if !table.primary_keys.is_empty() {
        let key_exprs = table
            .primary_keys
            .iter()
            .map(|key| column_expr(key))
            .collect::<Vec<_>>();
        let keys = raw.select(key_exprs)?.distinct()?;
        let before = runtime
            .lookup_source_before_by_pks(context, table, window, keys)
            .await?;
        let before = filter_deletes(before, change_column(table))?;
        project_frame(before, &columns)?
    } else {
        let empty = dataframe(context, Vec::new(), &table.schema)?;
        project_frame(empty, &columns)?
    };
    let (mut old_rows, mut new_rows) = (old_rows, new_rows);
    if let Some(filter) = filter {
        let predicate = parse_filter(context, &table.schema, filter)?;
        old_rows = old_rows.filter(predicate.clone())?;
        new_rows = new_rows.filter(predicate)?;
    }
    let weight_column = unique_weight_alias(&table.schema);
    let old_rows = old_rows.with_column(&weight_column, lit(-1i64))?;
    let new_rows = new_rows.with_column(&weight_column, lit(1i64))?;
    let frame = old_rows.union(new_rows)?;
    Ok(SignedSourceDelta {
        frame,
        weight_column,
    })
}

/// Encode a typed scalar value for a small text state table.  SQL NULL is
/// stored as a NULL state column (`None`).
pub(crate) fn encode_scalar_state_value(value: &ScalarValue) -> Option<String> {
    (!value.is_null()).then(|| value.to_string())
}

/// Decode a non-NULL typed scalar value from its state text.
pub(crate) fn decode_scalar_state_value(
    text: &str,
    data_type: &DataType,
) -> Option<ScalarValue> {
    ScalarValue::try_from_string(text.to_string(), data_type)
        .ok()
        .filter(|value| !value.is_null())
}

/// Materialize `batches` while preserving `schema` when the result has no
/// rows.  DataFusion's `read_batches` derives the schema from the first batch
/// and otherwise produces a zero-field frame.
pub(crate) fn materialize_batches(
    context: &SessionContext,
    batches: Vec<RecordBatch>,
    schema: &SchemaRef,
) -> Result<DataFrame> {
    if batches.is_empty() {
        dataframe(context, Vec::new(), schema)
    } else {
        Ok(context.read_batches(batches)?)
    }
}

/// Collect a refresh frame once into a memory table, preserving its schema
/// even when the frame produces no rows.
///
/// The caller must not assume the collected result is bounded by the size of
/// the source delta: a single changed key can fan out to many matching pairs.
pub(crate) async fn materialize_frame(
    context: &SessionContext,
    frame: DataFrame,
) -> Result<DataFrame> {
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    materialize_batches(context, batches, &schema)
}

/// The canonical identity of a refresh window.
///
/// Entries are `(source_table_id, partition_desc, from_version, to_version)`
/// and are sorted, so the same consumed window always produces the same key;
/// the key is persisted as `ivm.epochs.window_key` and is what makes a retried
/// window recognizable without touching the MV data.
pub fn window_key(identity: &[(String, String, i64, i64)]) -> String {
    let mut sorted = identity.to_vec();
    sorted.sort();
    sorted
        .iter()
        .map(|(source, partition, from, to)| format!("{source}|{partition}|{from}|{to}"))
        .collect::<Vec<_>>()
        .join(";")
}

/// Whether the refresh window still has to be applied.
enum WindowStart {
    /// The caller must apply the window with `EpochRecord::epoch`.
    Apply(Box<EpochRecord>),
    /// The window was already applied; only the cursor has to advance.
    AlreadyApplied(i64),
}

/// The current partition versions of a table, sorted by partition.
async fn output_partition_versions(
    client: &MetaDataClient,
    table: &IvmTable,
) -> Result<Vec<PartitionVersion>> {
    let mut versions = client
        .get_all_partition_info(&table.table_id)
        .await?
        .into_iter()
        .map(|partition| PartitionVersion {
            partition_desc: partition.partition_desc,
            version: i64::from(partition.version),
        })
        .collect::<Vec<_>>();
    versions.sort_by(|left, right| left.partition_desc.cmp(&right.partition_desc));
    Ok(versions)
}

fn ensure_append_only(source: &IvmTable, view_id: &str) -> Result<()> {
    if !source.primary_keys.is_empty() {
        return Err(report!(
            "view {view_id} source {} must be append-only (has primary keys)",
            source.table_name
        ));
    }
    Ok(())
}

/// Apply an optional side filter to a join input frame.
fn apply_side_filter(
    context: &SessionContext,
    frame: DataFrame,
    schema: &SchemaRef,
    filter: Option<&str>,
) -> Result<DataFrame> {
    match filter {
        Some(filter) => Ok(frame.filter(parse_filter(context, schema, filter)?)?),
        None => Ok(frame),
    }
}

fn column_expr(name: &str) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::Expr::Column(datafusion::common::Column::from_name(name))
}

/// The CDC change column of a source, when the table declares one and it is
/// part of the schema. `insert` / `delete` values are interpreted as changes;
/// update markers collapse through the primary-key merge before we inspect
/// them.
fn change_column(source: &IvmTable) -> Option<&str> {
    if let Some(column) = source.cdc_column.as_deref() {
        return source.schema.field_with_name(column).ok().map(|_| column);
    }
    // Sources written through the internal writer carry `rowKinds` even when
    // the table does not declare a CDC column.
    source
        .schema
        .field_with_name(IVM_ROW_KINDS_COLUMN)
        .ok()
        .map(|_| IVM_ROW_KINDS_COLUMN)
}

/// Drop the rows retracted by their change marker (`delete`) when the source
/// has a change column.
fn filter_deletes(frame: DataFrame, change_column: Option<&str>) -> Result<DataFrame> {
    match change_column {
        // A projected frame may not carry the change column; its source was
        // already read in current/before form, so there is no tombstone to
        // filter.
        Some(column) if frame.schema().field_with_name(None, column).is_err() => {
            Ok(frame)
        }
        Some(column) => Ok(frame.filter(column_expr(column).not_eq(lit("delete")))?),
        None => Ok(frame),
    }
}

/// Aggregate sum/count batches into `group_key -> (sum, count)`.
/// A SQL string literal.
fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The `key, ` select prefix of a group key list; empty for a global
/// aggregate.
fn key_select(columns: &[String]) -> String {
    if columns.is_empty() {
        String::new()
    } else {
        format!("{}, ", quoted_list(columns))
    }
}

/// The ` group by ...` suffix of a group key list; empty for a global
/// aggregate.
fn group_by_clause(columns: &[String]) -> String {
    if columns.is_empty() {
        String::new()
    } else {
        format!(" group by {}", quoted_list(columns))
    }
}

fn quoted_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|column| quote_ident(column))
        .collect::<Vec<_>>()
        .join(", ")
}

fn field_type(schema: &Schema, column: &str) -> Result<DataType> {
    Ok(schema.field_with_name(column)?.data_type().clone())
}

/// The result type of `SUM` over `value_type`, matching DataFusion's rules.
fn sum_result_type(value_type: &DataType) -> Result<DataType> {
    Ok(match value_type {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            DataType::Int64
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            DataType::UInt64
        }
        DataType::Float32 | DataType::Float64 => value_type.clone(),
        DataType::Decimal128(_, scale) => DataType::Decimal128(38, *scale),
        DataType::Decimal256(_, scale) => DataType::Decimal256(76, *scale),
        other => {
            return Err(report!("SUM is not supported for value type {other}"));
        }
    })
}

/// The intermediate sum type DataFusion's AVG uses for `value_type`: decimals
/// budget 13 extra digits (4 for the final averaging scale-up and 9 for the
/// row count) and widen from Decimal128 to Decimal256 when needed.
pub(crate) fn avg_sum_data_type(value_type: &DataType) -> Result<DataType> {
    Ok(match value_type {
        DataType::Decimal128(precision, scale) => {
            if precision.saturating_add(13) <= 38 {
                DataType::Decimal128(38, *scale)
            } else {
                DataType::Decimal256(76, *scale)
            }
        }
        DataType::Decimal256(_, scale) => DataType::Decimal256(76, *scale),
        other => sum_result_type(other)?,
    })
}

/// The result type of `AVG(value_column)`, matching DataFusion: numeric
/// inputs return Float64, decimals add four digits of precision and scale
/// (widening Decimal128 to Decimal256 when the precision would exceed 38).
fn avg_result_type(value_type: &DataType) -> Result<DataType> {
    Ok(match value_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => DataType::Float64,
        DataType::Decimal128(precision, scale) => {
            let precision = precision.saturating_add(4);
            let scale = scale.saturating_add(4).min(38);
            if precision <= 38 {
                DataType::Decimal128(precision, scale)
            } else {
                DataType::Decimal256(precision.min(76), scale.min(76))
            }
        }
        DataType::Decimal256(precision, scale) => DataType::Decimal256(
            precision.saturating_add(4).min(76),
            scale.saturating_add(4).min(76),
        ),
        other => {
            return Err(report!("AVG is not supported for value type {other}"));
        }
    })
}

fn validate_group_keys(
    source: &IvmTable,
    group_keys: &[String],
    view_id: &str,
) -> Result<()> {
    if group_keys.is_empty() {
        return Err(report!("view {view_id} needs at least one group key"));
    }
    for key in group_keys {
        source.schema.field_with_name(key).map_err(|_| {
            report!("view {view_id}: group key {key} is not in the source")
        })?;
    }
    Ok(())
}

/// `alias.column <> 'delete'` when the source has a change column.
fn source_delete_filter(alias: &str, change_column: Option<&str>) -> String {
    match change_column {
        Some(column) => format!("{alias}.{} <> 'delete'", quote_ident(column)),
        None => "true".to_string(),
    }
}

/// The SQL predicate matching rows whose marker retracts them (`delete`).
fn source_retract_condition(alias: &str, change_column: Option<&str>) -> String {
    match change_column {
        Some(column) => format!("{alias}.{} = 'delete'", quote_ident(column)),
        None => "false".to_string(),
    }
}

/// The signed aggregate expressions of an append-only CDC delta: rows with a
/// retraction marker subtract their contribution, the others add it.
fn signed_delta_exprs(
    alias: &str,
    value: Option<&str>,
    count_column: Option<&str>,
    aggregate_filter: Option<&str>,
    change_column: Option<&str>,
) -> (String, String, String) {
    let retract = source_retract_condition(alias, change_column);
    // The row count drives the groups, so it is never filtered.
    let count = format!("sum(case when {retract} then -1 else 1 end)");
    let filter = aggregate_filter
        .map(|filter| format!(" filter (where {filter})"))
        .unwrap_or_default();
    let sum = match value {
        Some(value) => {
            format!("sum(case when {retract} then -({value}) else ({value}) end){filter}")
        }
        None => "sum(0)".to_string(),
    };
    // The non-NULL count belongs to the count column, falling back to the
    // summed value.
    let nonnull = match count_column
        .map(quote_ident)
        .or_else(|| value.map(str::to_string))
    {
        Some(value) => {
            format!(
                "sum(case when {value} is null then 0 when {retract} then -1 else 1 end){filter}"
            )
        }
        None => count.clone(),
    };
    (sum, count, nonnull)
}

/// Aliases of the tables that a correlated subquery refers to from outside.
/// Columns of the inner table are resolved first: with a group key `s`,
/// `s.s` would be read as a field of that column, so a plain `s` or `src`
/// is not safe here.
const SOURCE_ALIAS: &str = "__ivm_current_source";
const OLD_SOURCE_ALIAS: &str = "__ivm_previous_source";
const STORED_ALIAS: &str = "__ivm_stored";
const RECOMPUTED_ALIAS: &str = "__ivm_recomputed";

fn key_join_condition(left: &str, right: &str, keys: &[String]) -> String {
    keys.iter()
        .map(|key| format!("{left}.{} = {right}.{}", quote_ident(key), quote_ident(key)))
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Null-safe key equality (`IS NOT DISTINCT FROM`), used wherever NULL is a
/// valid group/partition value (SQL groups NULLs together).
fn key_join_condition_null_safe(left: &str, right: &str, keys: &[String]) -> String {
    keys.iter()
        .map(|key| {
            format!(
                "({left}.{} IS NOT DISTINCT FROM {right}.{})",
                quote_ident(key),
                quote_ident(key)
            )
        })
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Add computed group-key columns to a lazy frame.  The frame stays lazy, so
/// a rebuild can register it without materializing the source.
fn project_group_keys_frame(
    context: &SessionContext,
    mut frame: DataFrame,
    schema: &SchemaRef,
    group_keys: &[String],
    group_exprs: &[String],
) -> Result<DataFrame> {
    if group_exprs.is_empty() {
        return Ok(frame);
    }
    let df_schema = DFSchema::try_from(schema.as_ref().clone())
        .map_err(|error| report!("invalid source schema: {error}"))?;
    for (key, expression) in group_keys.iter().zip(group_exprs) {
        let expression = context
            .state()
            .create_logical_expr(expression, &df_schema)
            .map_err(|error| {
                report!("invalid group expression {expression:?}: {error}")
            })?;
        frame = frame.with_column(key.as_str(), expression)?;
    }
    Ok(frame)
}

/// Cast the given columns of a frame to the types the materialized view
/// stores.  A source read may expose an optimized string view type
/// (`Utf8View`) while the state/MV schema stores `Utf8`; hash joins on the
/// group keys require both sides to use the same physical type.
pub(crate) fn cast_frame_columns(
    frame: DataFrame,
    target_schema: &arrow_schema::Schema,
    columns: &[String],
) -> Result<DataFrame> {
    let exprs = frame
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let expr = Expr::Column(Column::from_name(field.name()));
            if columns.iter().any(|column| column == field.name())
                && let Ok(target) = target_schema.field_with_name(field.name())
                && target.data_type() != field.data_type()
            {
                return datafusion::logical_expr::Expr::Cast(
                    datafusion::logical_expr::expr::Cast::new(
                        Box::new(expr),
                        target.data_type().clone(),
                    ),
                );
            }
            expr
        })
        .collect::<Vec<_>>();
    frame.select(exprs).map_err(Into::into)
}

tokio::task_local! {
    /// Epoch of the incremental window the current refresh is applying.
    /// Writes outside a window (a direct rebuild, for example) leave it unset.
    static CURRENT_REFRESH_EPOCH: Arc<AtomicI64>;
}

#[cfg_attr(not(feature = "distributed"), allow(dead_code))]
pub(crate) fn current_refresh_epoch() -> Option<i64> {
    CURRENT_REFRESH_EPOCH
        .try_with(|epoch| {
            let epoch = epoch.load(Ordering::Relaxed);
            (epoch >= 0).then_some(epoch)
        })
        .ok()
        .flatten()
}

/// The session used by full and incremental refreshes.  Keep the partition
/// count identical on both paths so a bootstrap and its first incremental
/// windows run with the same parallelism.
///
/// The config and runtime env come from the [`IvmRuntimeConfig`] installed by
/// the embedder, so every refresh shares the caller's memory pool and spill
/// manager instead of creating a second IVM-private runtime.
pub(crate) fn refresh_session() -> SessionContext {
    if let Some(factory) = crate::config::session_factory() {
        let started = std::time::Instant::now();
        match factory.create() {
            Ok(context) => {
                tracing::debug!(
                    target: "lakesoul_ivm::runtime",
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    "refresh session created"
                );
                return context;
            }
            Err(error) => {
                tracing::error!(
                    %error,
                    "could not create the configured refresh session; \
                     falling back to the local session template"
                );
            }
        }
    }
    with_join_build_side_rule(template_session(crate::config::template()))
}

/// Ensure a refresh session has the generic LakeSoul join rule before
/// DataFusion's `JoinSelection`.  Sessions created through the coordinator
/// factory already install it; embedded refresh sessions add it here so
/// composite join outputs still pick the smaller hash build side.
fn with_join_build_side_rule(context: SessionContext) -> SessionContext {
    let state = context.state();
    let mut rules = state.physical_optimizers().to_vec();
    if rules.iter().any(|rule| {
        rule.name() == "lakesoul_join_selection" || rule.name() == "ivm_join_build_side"
    }) {
        return context;
    }
    let position = rules
        .iter()
        .position(|rule| rule.name() == "join_selection")
        .unwrap_or(2.min(rules.len()));
    let memory_limit = match context.runtime_env().memory_pool.memory_limit() {
        datafusion::execution::memory_pool::MemoryLimit::Finite(bytes) => Some(bytes),
        datafusion::execution::memory_pool::MemoryLimit::Infinite
        | datafusion::execution::memory_pool::MemoryLimit::Unknown => None,
    };
    rules.insert(
        position,
        std::sync::Arc::new(
            lakesoul_io::physical_plan::LakeSoulJoinRule::for_memory_limit(memory_limit)
                .enforce_hash_budget(),
        ),
    );
    let state = datafusion::execution::SessionStateBuilder::new_from_existing(state)
        .with_physical_optimizer_rules(rules)
        .build();
    SessionContext::new_with_state(state)
}

/// A refresh session built from `config`'s template, for when no factory is
/// installed or the factory fails.
fn template_session(mut config: crate::config::IvmRuntimeConfig) -> SessionContext {
    // Refresh plans join wide state rows (for example the eight source row
    // identities) on internal streams.  The host session disables hash joins
    // for its range-scan writer, but refresh inputs are streaming providers:
    // SortMergeJoin would force a multi-column sort on every branch and make
    // physical optimization and execution scale with the key width.  The
    // distributed refresh factory already forces hash joins for the same
    // reason.
    config.session.options_mut().optimizer.prefer_hash_join = true;
    let context = SessionContext::new_with_config_rt(config.session, config.runtime);
    // Stored expressions were planned in the embedder's session and may call
    // its functions.
    for udf in config.scalar_functions {
        context.register_udf((*udf).clone());
    }
    ensure_memory_default_catalog(&context);
    install_keyed_lookup_planner(context)
}

/// Add the keyed-lookup extension planner to a plain DataFusion session.
///
/// Sessions created by `lakesoul-datafusion` already plan the extension node
/// through `LakeSoulPhysicalPlanner`; a bare `SessionContext` uses DataFusion's
/// default physical planner, which needs the extension planner explicitly.
pub fn install_keyed_lookup_planner(context: SessionContext) -> SessionContext {
    let state =
        datafusion::execution::SessionStateBuilder::new_from_existing(context.state())
            .with_query_planner(std::sync::Arc::new(
                keyed_plan::KeyedLookupQueryPlanner::default(),
            ))
            .build();
    SessionContext::new_with_state(with_keyed_lookup_rule(state))
}

/// Insert the keyed-lookup bucket rule before `JoinSelection`.
///
/// The rule restores a bucket shuffle that `EnsureRequirements` would
/// otherwise collapse to one partition.  It has to run before join selection:
/// a join planned as `CollectLeft` requires its left child to stay on one
/// partition, and restoring the shuffle afterwards would break that
/// invariant.
pub fn with_keyed_lookup_rule(
    state: datafusion::execution::SessionState,
) -> datafusion::execution::SessionState {
    let mut rules = state.physical_optimizers().to_vec();
    if rules
        .iter()
        .any(|rule| rule.name() == "ivm_keyed_lookup_bucket_shuffle")
    {
        return state;
    }
    let position = rules
        .iter()
        .position(|rule| rule.name() == "join_selection")
        .unwrap_or(2.min(rules.len()));
    rules.insert(
        position,
        std::sync::Arc::new(keyed_plan::IvmKeyedLookupRule),
    );
    datafusion::execution::SessionStateBuilder::new_from_existing(state)
        .with_physical_optimizer_rules(rules)
        .build()
}

/// Make sure the refresh session's default catalog/schema can hold the
/// temporary `IvmTableProvider`/`ViewTable` frames.
///
/// A bare `SessionContext` has only the `datafusion` memory catalog.  A
/// session template from a coordinator may name the LakeSoul catalog as its
/// default; its `SchemaProvider::register_table` rejects non-LakeSoul tables.
/// Register a memory catalog under that name instead.  Sessions built by
/// [`crate::config::IvmSessionFactory`] are already rewritten to a private
/// memory catalog by the coordinator implementation.
fn ensure_memory_default_catalog(context: &SessionContext) {
    let state = context.state();
    let options = state.config().options();
    let catalog_name = options.catalog.default_catalog.clone();
    let schema_name = options.catalog.default_schema.clone();
    let Some(catalog) = context.catalog(&catalog_name) else {
        let catalog = std::sync::Arc::new(MemoryCatalogProvider::new());
        let _ = catalog.register_schema(
            &schema_name,
            std::sync::Arc::new(MemorySchemaProvider::new()),
        );
        let _ = context.register_catalog(catalog_name, catalog);
        return;
    };
    if catalog.schema(&schema_name).is_none() {
        let _ = catalog.register_schema(
            &schema_name,
            std::sync::Arc::new(MemorySchemaProvider::new()),
        );
    }
}

/// Register a temporary relation under the name rendered SQL uses.  A plan
/// produced from a PostgreSQL session can carry a search_path qualifier
/// (`public.customer`), so create the catalog and schema first when the
/// refresh session does not have them yet.
pub(crate) fn register_relation(
    context: &SessionContext,
    name: &str,
    provider: Arc<dyn datafusion::catalog::TableProvider>,
) -> Result<()> {
    let reference = datafusion::common::TableReference::from(name);
    let config = context.copied_config();
    let catalog_name = reference
        .catalog()
        .unwrap_or(config.options().catalog.default_catalog.as_str());
    let schema_name = reference
        .schema()
        .unwrap_or(config.options().catalog.default_schema.as_str());
    let catalog = match context.catalog(catalog_name) {
        Some(catalog) => catalog,
        None => {
            let catalog = Arc::new(MemoryCatalogProvider::new());
            context.register_catalog(catalog_name, catalog.clone());
            catalog
        }
    };
    if catalog.schema(schema_name).is_none() {
        catalog
            .register_schema(schema_name, Arc::new(MemorySchemaProvider::new()))
            .map_err(|error| {
                report!("cannot register relation schema {schema_name}: {error}")
            })?;
    }
    context
        .register_table(reference, provider)
        .map_err(|error| report!("cannot register relation table {name}: {error}"))?;
    Ok(())
}

/// A refresh session without the distributed planner, for keyed lookup
/// subplans that the pinned distributed range shuffle cannot nest safely.
pub(crate) fn refresh_session_local() -> SessionContext {
    if let Some(factory) = crate::config::session_factory() {
        let started = std::time::Instant::now();
        match factory.create_local() {
            Ok(context) => {
                tracing::debug!(
                    target: "lakesoul_ivm::runtime",
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    "local refresh session created"
                );
                return context;
            }
            Err(error) => {
                tracing::error!(
                    %error,
                    "could not create the local refresh session; \
                     falling back to the configured refresh session"
                );
            }
        }
    }
    refresh_session()
}

/// Encodes the group-key columns of a batch into Arrow's canonical row
/// bytes.  Equal group keys produce identical bytes (nulls included), so a
/// single Binary column can be used as a hash-join key or as the primary key
/// of an internal state table; the pk locator can map those bytes to row
/// numbers directly.
pub(crate) struct GroupKeyRowEncoder {
    converter: RowConverter,
}

/// Build the `ivm_group_row` UDF for a set of group-key input types.
///
/// The encoder only depends on the Arrow types, so a distributed worker can
/// rebuild the same function from the types serialized next to the UDF name.
pub(crate) const GROUP_ROW_UDF: &str = "ivm_group_row";

pub(crate) fn group_row_udf_for_types(
    input_types: Vec<DataType>,
) -> Result<datafusion::logical_expr::ScalarUDF> {
    let encoder = Arc::new(GroupKeyRowEncoder::from_types(&input_types)?);
    Ok(datafusion::logical_expr::create_udf(
        GROUP_ROW_UDF,
        input_types,
        DataType::Binary,
        datafusion::logical_expr::Volatility::Immutable,
        Arc::new(move |args: &[datafusion::logical_expr::ColumnarValue]| {
            let arrays = datafusion::logical_expr::ColumnarValue::values_to_arrays(args)?;
            let rows = encoder.encode_columns(&arrays).map_err(|error| {
                datafusion::error::DataFusionError::Execution(error.to_string())
            })?;
            Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
                rows,
            )))
        }),
    ))
}

/// Name-resolved `ivm_group_row` used when a worker decodes a plan.
///
/// The coordinator's typed UDF is encoded by name (the distributed codec at
/// position 0 does not claim it), so the worker resolves it from its function
/// registry.  The decoder does not carry the group-key types, but the physical
/// expression does; build the row encoder from the actual argument arrays.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WorkerGroupRowUdf {
    signature: datafusion::logical_expr::Signature,
}

impl Default for WorkerGroupRowUdf {
    fn default() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for WorkerGroupRowUdf {
    fn name(&self) -> &str {
        GROUP_ROW_UDF
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[DataType],
    ) -> datafusion::error::Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        let arrays =
            datafusion::logical_expr::ColumnarValue::values_to_arrays(&args.args)?;
        let types = arrays
            .iter()
            .map(|array| array.data_type().clone())
            .collect::<Vec<_>>();
        let encoder = GroupKeyRowEncoder::from_types(&types).map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "rebuild ivm_group_row encoder: {error:?}"
            ))
        })?;
        let rows = encoder.encode_columns(&arrays).map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "encode ivm_group_row: {error:?}"
            ))
        })?;
        Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
            rows,
        )))
    }
}

/// The name-resolved `ivm_group_row` a worker registers before decoding.
pub fn worker_group_row_udf() -> Arc<datafusion::logical_expr::ScalarUDF> {
    Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
        WorkerGroupRowUdf::default(),
    ))
}

/// Stable name of the encoded join-key UDF.
///
/// The UDF only needs its argument types to rebuild the row encoder, so a
/// single name lets a worker resolve it from the plan without a per-plan
/// function name or a serialized closure.
pub(crate) const JOIN_KEY_UDF: &str = "ivm_join_key";

/// Name-resolved encoded join-key UDF.
///
/// The coordinator and its workers both build this implementation; the plan
/// codec carries no payload because the argument types in the physical
/// expression are enough to reconstruct the encoder.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WorkerJoinKeyUdf {
    signature: datafusion::logical_expr::Signature,
}

impl Default for WorkerJoinKeyUdf {
    fn default() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for WorkerJoinKeyUdf {
    fn name(&self) -> &str {
        JOIN_KEY_UDF
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[DataType],
    ) -> datafusion::error::Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        let arrays =
            datafusion::logical_expr::ColumnarValue::values_to_arrays(&args.args)?;
        let types = arrays
            .iter()
            .map(|array| array.data_type().clone())
            .collect::<Vec<_>>();
        let encoder = GroupKeyRowEncoder::from_types(&types).map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "rebuild ivm_join_key encoder: {error:?}"
            ))
        })?;
        let rows = encoder.encode_columns(&arrays).map_err(|error| {
            datafusion::error::DataFusionError::Execution(format!(
                "encode ivm_join_key: {error:?}"
            ))
        })?;
        Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
            rows,
        )))
    }
}

/// The name-resolved encoded join-key UDF a worker registers before decoding.
pub fn worker_join_key_udf() -> Arc<datafusion::logical_expr::ScalarUDF> {
    Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
        WorkerJoinKeyUdf::default(),
    ))
}

impl GroupKeyRowEncoder {
    pub(crate) fn from_types(types: &[DataType]) -> Result<Self> {
        let fields = types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                Field::new(format!("c{index}"), data_type.clone(), true)
            })
            .collect::<Vec<_>>();
        let schema = Schema::new(fields);
        let keys = (0..types.len())
            .map(|index| format!("c{index}"))
            .collect::<Vec<_>>();
        Self::new(&schema, &keys)
    }

    pub(crate) fn new(schema: &Schema, group_keys: &[String]) -> Result<Self> {
        let mut sort_fields = Vec::with_capacity(group_keys.len());
        for key in group_keys {
            let field = schema.field_with_name(key)?;
            sort_fields.push(SortField::new(field.data_type().clone()));
        }
        Ok(Self {
            converter: RowConverter::new(sort_fields)?,
        })
    }

    /// Encode the group-key columns directly, for a DataFusion scalar UDF.
    pub(crate) fn encode_columns(&self, columns: &[ArrayRef]) -> Result<BinaryArray> {
        let rows = self.converter.convert_columns(columns)?;
        let mut builder = BinaryBuilder::new();
        for row in 0..rows.num_rows() {
            builder.append_value(rows.row(row).as_ref());
        }
        Ok(builder.finish())
    }
}

/// The groups a refresh window can touch: the groups in the delta plus, for a
/// keyed source, the previous groups of the rows that changed.
fn affected_groups_sql(
    source: &IvmTable,
    group_keys: &[String],
    keyed: bool,
    filter: Option<&str>,
    changelog: bool,
) -> String {
    let keys = quoted_list(group_keys);
    let plain_where = filter_where(filter);
    if !keyed || changelog {
        return format!("select distinct {keys} from delta{plain_where}");
    }
    let pks = quoted_list(&source.primary_keys);
    let old_filter = format!(
        "{}{}",
        source_delete_filter(OLD_SOURCE_ALIAS, change_column(source)),
        filter_clause(filter),
    );
    let pk_match = key_join_condition(OLD_SOURCE_ALIAS, "p", &source.primary_keys);
    format!(
        "with delta_groups as (select distinct {keys} from delta{plain_where}), \
         delta_pks as (select distinct {pks} from delta), \
         old_groups as (select distinct {keys} from old {OLD_SOURCE_ALIAS} \
                        where {old_filter} \
                          and exists (select 1 from delta_pks p where {pk_match})) \
         select * from delta_groups union select * from old_groups"
    )
}

/// The MV range partitions an affected source row can live in.
///
/// Sound when the MV's partition columns are source partition columns, the MV
/// keys carry them and the source primary keys carry the source's partition
/// columns (a key cannot move between partitions).  Callers must have verified
/// that the MV materializes the partition column unchanged: the window/top-k
/// and row views carry the source primary keys, so a partition column drawn
/// from them is copied through as-is.
fn mv_partitions_for_source(
    mv: &IvmTable,
    source: &IvmTable,
    window: &SourceWindow,
) -> Option<Vec<(String, Vec<String>)>> {
    let mapping = mv
        .range_partition_columns
        .iter()
        .map(|column| (column.clone(), column.clone()))
        .collect::<Vec<_>>();
    mv_partitions_for_source_mapped(mv, source, window, &mapping)
}

/// The MV range partitions an affected source row can live in.
///
/// `mapping` maps a source column to the MV column that carries it (the same
/// name for most views, an alias for join outputs).  Sound when every MV
/// partition column maps to a source partition column, the source primary keys
/// carry its partition columns (a key cannot move between partitions) and the
/// MV keys carry the MV partition columns.  Callers must have verified that
/// the MV materializes the mapped column unchanged.
fn mv_partitions_for_source_mapped(
    mv: &IvmTable,
    source: &IvmTable,
    window: &SourceWindow,
    mapping: &[(String, String)],
) -> Option<Vec<(String, Vec<String>)>> {
    let mv_partitions = &mv.range_partition_columns;
    if mv_partitions.is_empty() {
        return None;
    }
    if !source
        .range_partition_columns
        .iter()
        .all(|column| source.primary_keys.contains(column))
    {
        return None;
    }
    let mut restriction = Vec::with_capacity(mv_partitions.len());
    for partition in mv_partitions {
        let (source_column, _) = mapping
            .iter()
            .find(|(_, mv_column)| mv_column == partition)?;
        if !source.range_partition_columns.contains(source_column)
            || !mv.primary_keys.contains(partition)
        {
            return None;
        }
        restriction.push((partition.clone(), Vec::new()));
    }
    for files in &window.added_files {
        let values = parse_partition_values(
            &files.partition_desc,
            &source.range_partition_columns,
        )?;
        for (mv_column, allowed) in restriction.iter_mut() {
            let source_column = mapping
                .iter()
                .find(|(_, mapped)| mapped == mv_column)
                .map(|(source, _)| source)?;
            let index = source
                .range_partition_columns
                .iter()
                .position(|candidate| candidate == source_column)?;
            let value = values.get(index)?.clone();
            if !allowed.contains(&value) {
                allowed.push(value);
            }
        }
    }
    restriction
        .iter()
        .all(|(_, allowed)| !allowed.is_empty())
        .then_some(restriction)
}

/// The result of streaming a refresh output into a table.
pub(crate) struct AppendOutcome {
    pub(crate) commit_ids: Vec<String>,
    /// Rows appended in total.
    pub(crate) rows: u64,
    /// Insert-kind rows.
    pub(crate) inserts: u64,
    /// Delete-kind rows.
    pub(crate) deletes: u64,
}

impl IvmRuntime {
    /// The partition versions of every auxiliary state table of a view.
    ///
    /// The MV is represented separately by `mv_versions`; state roles are
    /// sorted so the persisted snapshot is deterministic across retries.
    pub(crate) async fn state_versions(
        &self,
        view_id: &str,
    ) -> Result<Vec<StateVersion>> {
        let mut versions = Vec::new();
        for state in self.metadata.list_states(view_id).await? {
            if state.role == StateRole::Mv {
                continue;
            }
            let table = self.open_table_by_id(&state.table_id).await?;
            versions.push(StateVersion {
                role: state.role,
                table_id: state.table_id,
                versions: output_partition_versions(&self.client, &table).await?,
            });
        }
        versions.sort_by(|left, right| {
            (left.role.role_name(), &left.table_id)
                .cmp(&(right.role.role_name(), &right.table_id))
        });
        Ok(versions)
    }

    /// Rebuild mirror-style auxiliary state from the current MV.
    ///
    /// Window/top-k partition indexes, join pair indexes and the optional
    /// join output mirror all have the MV schema.  If a pending epoch committed
    /// the MV but missed one of these writes, they can be repaired in place
    /// without rebuilding the whole view.  Source-derived state (value-count,
    /// join side state, rank state) is intentionally left to the rebuild path.
    pub(crate) async fn repair_mirror_states(
        &self,
        view_id: &str,
        output: &IvmTable,
    ) -> Result<(Vec<String>, Vec<String>)> {
        let mut commit_ids = Vec::new();
        let mut repaired_tables = Vec::new();
        for state in self.metadata.list_states(view_id).await? {
            if state.table_id == output.table_id {
                continue;
            }
            let table = self.open_table_by_id(&state.table_id).await?;
            if state.role == StateRole::RankState {
                // The rank state is re-seeded from the source before the
                // window/top-k refresh opens the epoch; it is not a mirror of
                // the output and cannot be rebuilt from it.
                repaired_tables.push(state.table_id);
                continue;
            }
            let mirror = state.role == StateRole::JoinPairIndex
                || (state.role == StateRole::State
                    && table.schema.as_ref() == output.schema.as_ref());
            if !mirror {
                continue;
            }
            let context = refresh_session();
            let frame = self.current_table_frame(&context, output)?;
            let fields = table
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>();
            let frame = project_frame(frame, &fields)?;
            table.truncate(&self.client).await?;
            commit_ids.extend(
                append_dataframe(&table, &self.client, frame)
                    .await?
                    .commit_ids,
            );
            repaired_tables.push(state.table_id);
        }
        Ok((commit_ids, repaired_tables))
    }

    /// Whether a mirror/output pair is still at the partition versions the
    /// runtime last verified as in sync.  Metadata versions are cheap to
    /// refresh and change on every append, so a crash or an external writer
    /// invalidates the cached verification.
    pub(crate) async fn mirror_is_synced(
        &self,
        mirror: &IvmTable,
        output: &IvmTable,
    ) -> Result<bool> {
        let mirror_versions = output_partition_versions(&self.client, mirror).await?;
        let output_versions = output_partition_versions(&self.client, output).await?;
        let key = (mirror.table_id.clone(), output.table_id.clone());
        let cached = self
            .mirror_sync
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key)
            .cloned();
        Ok(cached.is_some_and(|entry| {
            entry.output_versions == output_versions
                && entry.mirror_versions == mirror_versions
        }))
    }

    /// Remember that a mirror/output pair just received the same write and is
    /// known to be in sync.  Best effort: a metadata failure only means the
    /// next refresh falls back to the epoch scan.
    pub(crate) async fn remember_mirror_synced(
        &self,
        mirror: &IvmTable,
        output: &IvmTable,
    ) {
        let Ok(mirror_versions) = output_partition_versions(&self.client, mirror).await
        else {
            return;
        };
        let Ok(output_versions) = output_partition_versions(&self.client, output).await
        else {
            return;
        };
        self.mirror_sync
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                (mirror.table_id.clone(), output.table_id.clone()),
                MirrorSyncEntry {
                    output_versions,
                    mirror_versions,
                },
            );
    }

    /// Record the current auxiliary state versions on a pending epoch.
    ///
    /// This is called immediately after the state portion of a refresh so a
    /// crash after that write but before the final commit remains detectable.
    pub(crate) async fn checkpoint_epoch_states(
        &self,
        record: &EpochRecord,
    ) -> Result<()> {
        #[cfg(debug_assertions)]
        if std::env::var_os("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT").is_some() {
            return Ok(());
        }
        let state_versions = self.state_versions(&record.view_id).await?;
        self.metadata
            .checkpoint_epoch_state_versions(record, &state_versions)
            .await
    }

    /// Mark an epoch committed together with the current auxiliary state
    /// versions.  All refresh paths go through this runtime method so a
    /// pending epoch can later verify that every state write completed.
    pub(crate) async fn mark_epoch_committed(
        &self,
        record: &EpochRecord,
        mv_versions: &[PartitionVersion],
        commit_ids: &[String],
    ) -> Result<()> {
        finalize_commit_plan().await?;
        let state_versions = self.state_versions(&record.view_id).await?;
        self.metadata
            .mark_epoch_committed_with_states(
                record,
                mv_versions,
                commit_ids,
                &state_versions,
            )
            .await
    }

    /// The estimated live row count of a view, when known.
    pub(crate) fn known_view_rows(&self, view_id: &str) -> Option<u64> {
        self.view_rows
            .lock()
            .ok()
            .and_then(|rows| rows.get(view_id).copied())
    }

    /// Replace the estimated live row count of a view.
    pub(crate) fn set_view_rows(&self, view_id: &str, rows: u64) {
        if let Ok(mut counts) = self.view_rows.lock() {
            counts.insert(view_id.to_string(), rows);
        }
    }

    /// Apply an incremental round to the estimated live row count.
    pub(crate) fn adjust_view_rows(&self, view_id: &str, inserts: u64, deletes: u64) {
        if let Ok(mut counts) = self.view_rows.lock()
            && let Some(rows) = counts.get_mut(view_id)
        {
            *rows = rows.saturating_sub(deletes).saturating_add(inserts);
        }
    }
}

/// The files a refresh output produced, before publication.
pub(crate) struct WrittenFiles {
    pub(crate) files: Vec<DataFileInfo>,
    /// Insert-kind plus delete-kind rows.
    pub(crate) rows: u64,
    /// Insert-kind rows.
    pub(crate) inserts: u64,
    /// Delete-kind rows.
    pub(crate) deletes: u64,
}

/// Execute a refresh data frame and write its batches as they arrive.
///
/// The driver never holds the whole output: DataFusion streams batches into
/// one rolling writer, which flushes a bounded sort/write window at a time.
/// Publication is left to the caller, so a distributed refresh can have
/// workers write and the driver commit every file once.
pub(crate) async fn write_dataframe(
    table: &IvmTable,
    frame: DataFrame,
) -> Result<WrittenFiles> {
    #[cfg(feature = "distributed")]
    if crate::config::session_factory().is_some() {
        return write_dataframe_distributed(table, frame).await;
    }
    write_dataframe_local(table, frame).await
}

/// Execute a refresh plan on the coordinator and write its batches locally.
async fn write_dataframe_local(
    table: &IvmTable,
    frame: DataFrame,
) -> Result<WrittenFiles> {
    use futures::StreamExt;
    let mut stream = frame.execute_stream().await?;
    let mut writer = table.writer().await?;
    let mut written_rows = 0u64;
    let mut inserts = 0u64;
    let mut deletes = 0u64;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        written_rows += batch.num_rows() as u64;
        if let Ok(index) = batch.schema().index_of(IVM_ROW_KINDS_COLUMN)
            && let Some(kinds) = batch
                .column(index)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
        {
            for row in 0..kinds.len() {
                match kinds.value(row) {
                    "insert" => inserts += 1,
                    "delete" => deletes += 1,
                    _ => {}
                }
            }
        }
        // DataFusion plans string expressions as `Utf8View`; the physical
        // table stores `Utf8`.  Every write path funnels through here, so cast
        // once instead of relying on each view kind.
        let batch = table.cast_batch(batch)?;
        let started = std::time::Instant::now();
        writer.write_record_batch(batch).await?;
        crate::observability::add_write_time(started.elapsed());
    }
    let started = std::time::Instant::now();
    let outputs = writer.flush_and_close().await?;
    crate::observability::add_write_time(started.elapsed());
    let files = table.output_files(outputs, written_rows);
    Ok(WrittenFiles {
        files,
        rows: inserts + deletes,
        inserts,
        deletes,
    })
}

/// Execute a refresh output plan and collect the worker file descriptors.
///
/// The physical optimizer rule wraps the plan with `IvmRefreshSinkExec`; the
/// output is then one small `TaskOutput` row per worker partition instead of
/// the table rows.  The coordinator commits the returned files through the
/// normal `append_dataframe` path.
#[cfg(feature = "distributed")]
async fn write_dataframe_distributed(
    table: &IvmTable,
    frame: DataFrame,
) -> Result<WrittenFiles> {
    use futures::StreamExt;

    let expected_epoch = if table.schema.field_with_name(IVM_EPOCH_COLUMN).is_ok() {
        current_refresh_epoch()
    } else {
        None
    };
    let sink_spec = crate::distributed::IvmSinkSpec {
        table: table.clone(),
        epoch: expected_epoch,
    };
    let plan_started = std::time::Instant::now();
    let plan = crate::distributed::IVM_SINK_SPEC
        .scope(sink_spec, async { frame.create_physical_plan().await })
        .await?;
    trace_distributed_plan("single sink", &plan);
    let sink_applied = plan
        .schema()
        .metadata()
        .get(crate::distributed::IVM_TASK_OUTPUT_SCHEMA_MARKER)
        .map(String::as_str)
        == Some("true");
    if !sink_applied {
        return write_dataframe_local(table, frame).await;
    }
    let plan_ms = plan_started.elapsed().as_secs_f64() * 1000.0;

    let execute_started = std::time::Instant::now();
    let mut stream =
        datafusion::physical_plan::execute_stream(plan, frame.task_ctx().into())?;
    let mut files = Vec::new();
    let mut rows = 0u64;
    let mut inserts = 0u64;
    let mut deletes = 0u64;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let schema = batch.schema();
        let task_index = schema.index_of("task_id")?;
        let table_index = schema.index_of("table_id")?;
        let epoch_index = schema.index_of("epoch")?;
        let files_index = schema.index_of("files")?;
        let rows_index = schema.index_of("rows")?;
        let inserts_index = schema.index_of("inserts")?;
        let deletes_index = schema.index_of("deletes")?;
        let task_ids = batch
            .column(task_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt32Array>()
            .ok_or_else(|| rootcause::report!("IVM task output has no task_id"))?;
        let table_ids = batch
            .column(table_index)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| rootcause::report!("IVM task output has no table_id"))?;
        let epochs = batch
            .column(epoch_index)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .ok_or_else(|| rootcause::report!("IVM task output has no epoch"))?;
        let encoded_files = batch
            .column(files_index)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| rootcause::report!("IVM task output has no files"))?;
        let task_rows = batch
            .column(rows_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| rootcause::report!("IVM task output has no rows"))?;
        let task_inserts = batch
            .column(inserts_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| rootcause::report!("IVM task output has no inserts"))?;
        let task_deletes = batch
            .column(deletes_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| rootcause::report!("IVM task output has no deletes"))?;
        for row in 0..batch.num_rows() {
            let task_id = task_ids.value(row);
            let output_table = table_ids.value(row);
            if output_table != table.table_id {
                return Err(rootcause::report!(
                    "IVM task {task_id} wrote table {output_table}, expected {}",
                    table.table_id
                ));
            }
            if let Some(expected) = expected_epoch
                && epochs.value(row) != expected
            {
                return Err(rootcause::report!(
                    "IVM task {task_id} wrote epoch {}, expected {expected}",
                    epochs.value(row)
                ));
            }
            let task_files: Vec<DataFileInfo> =
                serde_json::from_str(encoded_files.value(row)).map_err(|error| {
                    rootcause::report!("decode IVM task {task_id} file list: {error}")
                })?;
            files.extend(task_files);
            rows += task_rows.value(row);
            inserts += task_inserts.value(row);
            deletes += task_deletes.value(row);
        }
    }
    let execute_ms = execute_started.elapsed().as_secs_f64() * 1000.0;
    tracing::debug!(
        target: "lakesoul_ivm::runtime",
        table = %table.table_name,
        plan_ms,
        execute_ms,
        rows = inserts + deletes,
        inserts,
        deletes,
        "distributed write timings"
    );
    Ok(WrittenFiles {
        files,
        rows,
        inserts,
        deletes,
    })
}

#[cfg(feature = "distributed")]
fn trace_distributed_plan(
    label: &str,
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) {
    tracing::debug!(
        target: "lakesoul_ivm::plan",
        pid = std::process::id(),
        "{label} plan:\n{}",
        datafusion_distributed::display_plan_ascii(plan.as_ref(), false)
    );
}

/// One state/MV pair written by a keyed refresh output.
pub(crate) struct DualWriteOutcome {
    pub(crate) mv_ids: Vec<String>,
    pub(crate) state_ids: Vec<String>,
    pub(crate) state_rows: u64,
    pub(crate) mv_rows: u64,
}

/// Execute a refresh that produces a state row and its MV row together.
///
/// A distributed refresh writes both tables on the workers through
/// [`crate::distributed::IvmDualSinkExec`]; the coordinator only commits the
/// returned files.  The local path writes both tables from the same stream.
pub(crate) async fn write_dataframe_dual(
    state: &IvmTable,
    mv: &IvmTable,
    client: &MetaDataClient,
    frame: DataFrame,
) -> Result<DualWriteOutcome> {
    #[cfg(feature = "distributed")]
    if crate::config::session_factory().is_some() {
        return write_dataframe_dual_distributed(state, mv, client, frame).await;
    }
    write_dataframe_dual_local(state, mv, client, frame).await
}

async fn write_dataframe_dual_local(
    state: &IvmTable,
    mv: &IvmTable,
    client: &MetaDataClient,
    frame: DataFrame,
) -> Result<DualWriteOutcome> {
    use futures::StreamExt;
    let state_suppressed = target_writes_suppressed(&state.table_id);
    let mv_suppressed = target_writes_suppressed(&mv.table_id);
    if state_suppressed && mv_suppressed {
        return Ok(DualWriteOutcome {
            mv_ids: Vec::new(),
            state_ids: Vec::new(),
            state_rows: 0,
            mv_rows: 0,
        });
    }
    let mut stream = frame.execute_stream().await?;
    let mut state_writer = state.writer().await?;
    let mut mv_writer = mv.writer().await?;
    let mut state_rows = 0u64;
    let mut mv_rows = 0u64;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let mv_batch = project_batch_columns(&batch, &mv.schema)?;
        state_rows += batch.num_rows() as u64;
        mv_rows += mv_batch.num_rows() as u64;
        let state_batch = state.cast_batch(batch)?;
        let mv_batch = mv.cast_batch(mv_batch)?;
        state_writer.write_record_batch(state_batch).await?;
        mv_writer.write_record_batch(mv_batch).await?;
    }
    let state_files =
        state.output_files(state_writer.flush_and_close().await?, state_rows);
    let mv_files = mv.output_files(mv_writer.flush_and_close().await?, mv_rows);
    let state_ids = if state_suppressed {
        Vec::new()
    } else {
        state.commit_files(client, state_files).await?
    };
    let mv_ids = if mv_suppressed {
        Vec::new()
    } else {
        mv.commit_files(client, mv_files).await?
    };
    Ok(DualWriteOutcome {
        mv_ids,
        state_ids,
        state_rows,
        mv_rows,
    })
}

#[cfg(feature = "distributed")]
async fn write_dataframe_dual_distributed(
    state: &IvmTable,
    mv: &IvmTable,
    client: &MetaDataClient,
    frame: DataFrame,
) -> Result<DualWriteOutcome> {
    use futures::StreamExt;
    let state_suppressed = target_writes_suppressed(&state.table_id);
    let mv_suppressed = target_writes_suppressed(&mv.table_id);
    if state_suppressed && mv_suppressed {
        return Ok(DualWriteOutcome {
            mv_ids: Vec::new(),
            state_ids: Vec::new(),
            state_rows: 0,
            mv_rows: 0,
        });
    }
    let expected_epoch = if state.schema.field_with_name(IVM_EPOCH_COLUMN).is_ok() {
        current_refresh_epoch()
    } else {
        None
    };
    let spec = crate::distributed::IvmDualSinkSpec {
        state: state.clone(),
        mv: mv.clone(),
        mv_schema: mv.schema.clone(),
        epoch: expected_epoch,
    };
    let plan_started = std::time::Instant::now();
    let plan = crate::distributed::IVM_DUAL_SINK_SPEC
        .scope(spec, async { frame.create_physical_plan().await })
        .await?;
    trace_distributed_plan("dual sink", &plan);
    let applied = plan
        .schema()
        .metadata()
        .get(crate::distributed::IVM_TASK_OUTPUT_SCHEMA_MARKER)
        .map(String::as_str)
        == Some("true");
    if !applied {
        return write_dataframe_dual_local(state, mv, client, frame).await;
    }
    let plan_ms = plan_started.elapsed().as_secs_f64() * 1000.0;
    let execute_started = std::time::Instant::now();

    let mut stream =
        datafusion::physical_plan::execute_stream(plan, frame.task_ctx().into())?;
    let mut state_files: Vec<DataFileInfo> = Vec::new();
    let mut mv_files: Vec<DataFileInfo> = Vec::new();
    let mut state_rows = 0u64;
    let mut mv_rows = 0u64;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let schema = batch.schema();
        let task_index = schema.index_of("task_id")?;
        let table_index = schema.index_of("table_id")?;
        let epoch_index = schema.index_of("epoch")?;
        let files_index = schema.index_of("files")?;
        let rows_index = schema.index_of("rows")?;
        let task_ids = batch
            .column(task_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt32Array>()
            .ok_or_else(|| rootcause::report!("IVM dual task output has no task_id"))?;
        let table_ids = batch
            .column(table_index)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| rootcause::report!("IVM dual task output has no table_id"))?;
        let epochs = batch
            .column(epoch_index)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .ok_or_else(|| rootcause::report!("IVM dual task output has no epoch"))?;
        let encoded_files = batch
            .column(files_index)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| rootcause::report!("IVM dual task output has no files"))?;
        let task_rows = batch
            .column(rows_index)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| rootcause::report!("IVM dual task output has no rows"))?;
        for row in 0..batch.num_rows() {
            let task_id = task_ids.value(row);
            let output_table = table_ids.value(row);
            if let Some(expected) = expected_epoch
                && epochs.value(row) != expected
            {
                return Err(rootcause::report!(
                    "IVM dual task {task_id} wrote epoch {}, expected {expected}",
                    epochs.value(row)
                ));
            }
            let files: Vec<DataFileInfo> = serde_json::from_str(encoded_files.value(row))
                .map_err(|error| {
                    rootcause::report!(
                        "decode IVM dual task {task_id} file list: {error}"
                    )
                })?;
            if output_table == state.table_id {
                state_files.extend(files);
                state_rows += task_rows.value(row);
            } else if output_table == mv.table_id {
                mv_files.extend(files);
                mv_rows += task_rows.value(row);
            } else {
                return Err(rootcause::report!(
                    "IVM dual task {task_id} wrote unexpected table {output_table}"
                ));
            }
        }
    }
    let execute_ms = execute_started.elapsed().as_secs_f64() * 1000.0;
    let commit_started = std::time::Instant::now();
    let state_ids = if state_suppressed {
        Vec::new()
    } else {
        state.commit_files(client, state_files).await?
    };
    let mv_ids = if mv_suppressed {
        Vec::new()
    } else {
        mv.commit_files(client, mv_files).await?
    };
    let commit_ms = commit_started.elapsed().as_secs_f64() * 1000.0;
    tracing::debug!(
        target: "lakesoul_ivm::runtime",
        state = %state.table_name,
        mv = %mv.table_name,
        plan_ms,
        execute_ms,
        commit_ms,
        state_rows,
        mv_rows,
        "distributed dual write timings"
    );
    Ok(DualWriteOutcome {
        mv_ids,
        state_ids,
        state_rows,
        mv_rows,
    })
}

/// Select the columns of `schema` from `batch` by name.
pub(crate) fn project_batch_columns(
    batch: &RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                rootcause::report!("state merge is missing column {}", field.name())
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

/// Collapse an update's `delete(old)` + `insert(new)` pair into the insert.
///
/// Merge-on-read keeps the newest row for a primary key inside one physical
/// partition and writer bucket, so the delete is redundant when the same
/// identity is replaced by an insert.  A move to another partition keeps both
/// rows.  The helper is a no-op for rebuild snapshots (no deletes), state
/// tables (a different file format) and views with a consumer that needs the
/// old row: a direct `SUM`/`COUNT` view or the target sink (a target partition
/// move must delete the old partition's row).
///
/// When the full changelog is kept, the union is delete-first: merge-on-read
/// keeps the last row for a key and a tombstone written last would hide the
/// updated row. The union only fixes the plan order, so callers that build the
/// two frames separately must finalize it with a `(key, rowKinds)` sort; see
/// [`collapse_update_delta`] for a frame that is already ordered.
pub(crate) async fn collapse_update_deletes(
    metadata: &IvmMetadata,
    context: &SessionContext,
    table: &IvmTable,
    inserts: DataFrame,
    deletes: DataFrame,
) -> Result<DataFrame> {
    if table.primary_keys.is_empty() || table.file_format != internal_file_format() {
        return Ok(inserts.union(deletes)?);
    }
    if metadata.has_changelog_consumer(&table.table_id).await? {
        // Keep both rows of an update, with the tombstone first. The union
        // alone does not serialize the two branches, so callers finalize with
        // a (key, rowKinds) sort before writing.
        return Ok(deletes.union(inserts)?);
    }
    let mut identity = table.primary_keys.clone();
    for column in table
        .range_partition_columns
        .iter()
        .chain(table.effective_bucket_columns())
    {
        if !identity.contains(column) {
            identity.push(column.clone());
        }
    }
    // A nullable group/window key can be NULL.  A regular equi-join treats
    // NULL as unequal, which would keep the update's delete and let the
    // writer/merge order decide whether the row survives.
    let plan = LogicalPlanBuilder::new(deletes.logical_plan().clone())
        .join_detailed(
            inserts.logical_plan().clone(),
            JoinType::LeftAnti,
            (identity.clone(), identity.clone()),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()?;
    let deletes = DataFrame::new(context.state(), plan);
    Ok(inserts.union(deletes)?)
}

/// Collapse the delete side of a refresh SQL frame into its inserts.
///
/// Only for incremental frames that can contain both kinds; a rebuild frame is
/// insert-only and must skip the extra distinct.  The frame order is not
/// significant after the collapse: at most one row remains per physical
/// identity (a partition move keeps its two rows in different partitions).
///
/// A table with a changelog consumer keeps both rows of an update, and their
/// order matters: merge-on-read keeps the last row for a key and the logical
/// reader hides a tombstone, so a delete written last would make the updated
/// row disappear. The refresh SQL already orders the frame by
/// `(keys, "rowKinds")` with `"delete" < "insert"`, so keep it intact instead of
/// splitting it and unioning the two sides back (which loses that order).
pub(crate) async fn collapse_update_delta(
    metadata: &IvmMetadata,
    context: &SessionContext,
    table: &IvmTable,
    frame: DataFrame,
) -> Result<DataFrame> {
    if table.primary_keys.is_empty() || table.file_format != internal_file_format() {
        return Ok(frame);
    }
    if metadata.has_changelog_consumer(&table.table_id).await? {
        return Ok(frame);
    }
    let kinds = Expr::Column(Column::from_name(IVM_ROW_KINDS_COLUMN));
    let inserts = frame.clone().filter(kinds.clone().eq(lit("insert")))?;
    let deletes = frame.filter(kinds.eq(lit("delete")))?;
    collapse_update_deletes(metadata, context, table, inserts, deletes).await
}

/// Write a refresh data frame and publish its files in one commit.
pub(crate) async fn append_dataframe(
    table: &IvmTable,
    client: &MetaDataClient,
    frame: DataFrame,
) -> Result<AppendOutcome> {
    if target_writes_suppressed(&table.table_id) {
        // The MV is already published for this recovery window; skip the
        // output plan entirely and only let the state writes run.
        return Ok(AppendOutcome {
            commit_ids: Vec::new(),
            rows: 0,
            inserts: 0,
            deletes: 0,
        });
    }
    let written = write_dataframe(table, frame).await?;
    let commit_ids = table.commit_files(client, written.files).await?;
    Ok(AppendOutcome {
        commit_ids,
        rows: written.rows,
        inserts: written.inserts,
        deletes: written.deletes,
    })
}

/// One table commit recorded in the active refresh plan.
pub(crate) struct CommitPlanEntryHandle {
    id: String,
    is_target: bool,
    metadata: IvmMetadata,
    record: EpochRecord,
    plan: CommitPlan,
}

/// Persist a table's staged files before their commit.
///
/// Called from [`IvmTable::commit_files`] for every table a refresh writes.
/// The entry is checkpointed before the commit, so a coordinator that dies
/// between staging and publishing can replay exactly the staged files.
pub(crate) async fn commit_plan_before_commit(
    table_id: &str,
    files: &[DataFileInfo],
) -> Result<Option<CommitPlanEntryHandle>> {
    if files.is_empty() {
        return Ok(None);
    }
    let recorded = COMMIT_PLAN
        .try_with(|slot| {
            let mut slot = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let context = slot.as_mut()?;
            let id = context.plan.record(table_id, files.to_vec());
            let is_target = table_id == context.target_table_id;
            if is_target {
                // The target is the last write of the refresh; once its
                // files are staged the plan describes every write.
                #[cfg(debug_assertions)]
                let skip_complete =
                    std::env::var_os("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE").is_some();
                #[cfg(not(debug_assertions))]
                let skip_complete = false;
                if !skip_complete {
                    context.plan.complete = true;
                }
            } else if context.plan.complete {
                // A write after the target means the invariant above does
                // not hold for this shape; keep the plan recoverable only
                // through the finalize below.
                context.plan.complete = false;
            }
            Some((
                id,
                is_target,
                context.metadata.clone(),
                context.record.clone(),
                context.plan.clone(),
            ))
        })
        .ok()
        .flatten();
    let Some((id, is_target, metadata, record, plan)) = recorded else {
        return Ok(None);
    };
    metadata
        .checkpoint_epoch_commit_plan(&record, &plan)
        .await?;
    #[cfg(debug_assertions)]
    if !is_target
        && std::env::var_os("LAKESOUL_IVM_TEST_ABORT_BEFORE_STATE_COMMIT").is_some()
    {
        return Err(rootcause::report!(
            "injected coordinator crash before state commit for epoch {}",
            record.epoch
        ));
    }
    #[cfg(debug_assertions)]
    if is_target {
        if let Some(path) = std::env::var_os("LAKESOUL_IVM_TEST_PLAN_MARKER") {
            std::fs::write(path, record.epoch.to_string())?;
        }
        if std::env::var_os("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN").is_some() {
            return Err(rootcause::report!(
                "injected coordinator crash after commit plan for epoch {}",
                record.epoch
            ));
        }
        if std::env::var_os("LAKESOUL_IVM_TEST_PAUSE_AFTER_COMMIT_PLAN").is_some() {
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        }
    }
    Ok(Some(CommitPlanEntryHandle {
        id,
        is_target,
        metadata,
        record,
        plan,
    }))
}

/// Mark a recorded entry committed and persist the plan.
pub(crate) async fn commit_plan_after_commit(
    handle: Option<CommitPlanEntryHandle>,
    commit_ids: &[String],
) -> Result<()> {
    let Some(handle) = handle else {
        return Ok(());
    };
    let planned = COMMIT_PLAN
        .try_with(|slot| {
            let mut slot = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let context = slot.as_mut()?;
            context.plan.mark_committed(&handle.id, commit_ids.to_vec());
            Some((
                context.metadata.clone(),
                context.record.clone(),
                context.plan.clone(),
            ))
        })
        .ok()
        .flatten();
    let (metadata, record, plan) = match planned {
        Some(planned) => planned,
        // The task-local is only cleared between refreshes; fall back to the
        // handle so a commit already accepted by LakeSoul is still recorded.
        None => {
            let mut plan = handle.plan.clone();
            plan.mark_committed(&handle.id, commit_ids.to_vec());
            (handle.metadata.clone(), handle.record.clone(), plan)
        }
    };
    metadata
        .checkpoint_epoch_commit_plan(&record, &plan)
        .await?;
    #[cfg(debug_assertions)]
    if !handle.is_target
        && std::env::var_os("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT").is_some()
    {
        return Err(rootcause::report!(
            "injected coordinator crash after state commit for epoch {}",
            record.epoch
        ));
    }
    #[cfg(debug_assertions)]
    if handle.is_target {
        if let Some(path) = std::env::var_os("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER") {
            std::fs::write(path, record.epoch.to_string())?;
        }
        if std::env::var_os("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT").is_some() {
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        }
    }
    Ok(())
}

/// Mark the active plan complete once the refresh finished writing.
///
/// This covers a refresh whose target write is empty (no files), and is a
/// second chance for shapes that write something after the target.
async fn finalize_commit_plan() -> Result<()> {
    #[cfg(debug_assertions)]
    if std::env::var_os("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE").is_some() {
        return Ok(());
    }
    let planned = COMMIT_PLAN
        .try_with(|slot| {
            let mut slot = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let context = slot.as_mut()?;
            context.plan.complete = true;
            Some((
                context.metadata.clone(),
                context.record.clone(),
                context.plan.clone(),
            ))
        })
        .ok()
        .flatten();
    let Some((metadata, record, plan)) = planned else {
        return Ok(());
    };
    metadata.checkpoint_epoch_commit_plan(&record, &plan).await
}

fn apply_filters(mut frame: DataFrame, filters: Vec<Expr>) -> Result<DataFrame> {
    for filter in filters {
        frame = frame.filter(filter)?;
    }
    Ok(frame)
}

/// Project a lazy frame to `columns`, in order, by name.
fn project_frame(frame: DataFrame, columns: &[String]) -> Result<DataFrame> {
    if columns.is_empty() {
        return Ok(frame);
    }
    // `col()` lower-cases, but internal columns such as `rowKinds` are
    // case-sensitive.
    let exprs: Vec<Expr> = columns
        .iter()
        .map(|column| {
            Expr::Column(datafusion::common::Column::from_name(column.as_str()))
        })
        .collect();
    frame.select(exprs).map_err(Into::into)
}

/// Count a lazy frame's rows by draining its stream; nothing is collected.
/// Log the process RSS at a debug checkpoint when debug logging is enabled.
pub(crate) fn trace_rss(label: &str) {
    if !tracing::enabled!(tracing::Level::DEBUG) {
        return;
    }
    let rss_mb = std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| {
            value
                .trim()
                .trim_end_matches(" kB")
                .trim()
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(0)
        / 1024;
    tracing::debug!(rss_mb, label, "rss checkpoint");
}

pub(crate) async fn count_frame_rows(frame: DataFrame) -> Result<u64> {
    use futures::StreamExt;
    let mut stream = frame.execute_stream().await?;
    let mut rows = 0u64;
    while let Some(batch) = stream.next().await {
        rows += batch?.num_rows() as u64;
    }
    Ok(rows)
}

fn dataframe(
    context: &SessionContext,
    batches: Vec<RecordBatch>,
    schema: &SchemaRef,
) -> Result<DataFrame> {
    let table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(
        datafusion::datasource::memory::MemTable::try_new(schema.clone(), vec![batches])?,
    );
    Ok(context.read_table(table)?)
}

/// The columns a refresh batch orders its deletes and inserts by: the MV's
/// primary keys, so the delete a refresh writes always precedes the insert
/// that replaces the same row — whatever the group keys look like and
/// whether or not their payloads are NULL.  Falls back to the group keys for
/// an MV declared without a primary key (or one outside the batch's columns);
/// callers append `"rowKinds"` after these columns.
fn refresh_order_columns(mv: &IvmTable, keys: &[String]) -> Vec<String> {
    let order = mv
        .primary_keys
        .iter()
        .filter(|key| keys.contains(key))
        .cloned()
        .collect::<Vec<_>>();
    if order.is_empty() {
        keys.to_vec()
    } else {
        order
    }
}

/// An Arrow schema with `columns` in the given order.
fn project_schema(schema: &Schema, columns: &[String]) -> Result<SchemaRef> {
    let fields = columns
        .iter()
        .map(|column| {
            schema
                .field_with_name(column)
                .map(|field| Arc::new(field.clone()))
                .map_err(|_| report!("column {column} is not part of the schema"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// The plain columns a rendered filter references.
pub(crate) fn filter_columns(
    context: &SessionContext,
    schema: &SchemaRef,
    filter: &str,
) -> Result<Vec<String>> {
    let expression = parse_filter(context, schema, filter)?;
    Ok(expression
        .column_refs()
        .into_iter()
        .map(|column| column.name.clone())
        .collect())
}

/// Parse a persisted filter predicate into a logical expression.
pub(crate) fn parse_filter(
    context: &SessionContext,
    schema: &SchemaRef,
    filter: &str,
) -> Result<Expr> {
    let df_schema = DFSchema::try_from(schema.as_ref().clone())
        .map_err(|error| report!("invalid filter schema: {error}"))?;
    context
        .state()
        .create_logical_expr(filter, &df_schema)
        .map_err(|error| report!("invalid filter {filter:?}: {error}"))
}

/// Validate a `HAVING` predicate against the MV columns it references.
fn validate_having(
    view_id: &str,
    mv_schema: &SchemaRef,
    having: Option<&str>,
) -> Result<()> {
    let Some(having) = having else {
        return Ok(());
    };
    let context = refresh_session();
    parse_filter(&context, mv_schema, having)
        .map_err(|error| report!("view {view_id}: invalid HAVING: {error}"))?;
    Ok(())
}

/// The temporary registration the scalar filter is planned against.
const ROW_FILTER_SOURCE: &str = "__ivm_row_filter_source";

/// The conjunction of a row view's filter, when it has one.
async fn row_filter_predicate(
    context: &SessionContext,
    view: &RowView,
) -> Result<Option<Expr>> {
    let Some(filter) = view.filter.as_deref() else {
        return Ok(None);
    };
    if view.scalar.is_none() {
        return Ok(Some(parse_filter(context, &view.source.schema, filter)?));
    }
    parse_scalar_filter(context, view, filter).await.map(Some)
}

/// A row filter whose scalar subqueries are replaced by their maintained
/// values, so evaluating it no longer re-scans the scalar inputs.  The
/// persisted filter is parsed and its scalar nodes are bound to typed
/// literals in the logical expression; if any node cannot be matched the
/// caller falls back to evaluating the original expression.
async fn row_filter_predicate_with_values(
    context: &SessionContext,
    view: &RowView,
    values: &[ScalarValue],
) -> Result<Option<Expr>> {
    let Some(filter) = view.filter.as_deref() else {
        return Ok(None);
    };
    let Some(scalar) = &view.scalar else {
        return Ok(None);
    };
    if scalar.values.is_empty() || scalar.values.len() != values.len() {
        return Ok(None);
    }
    let predicate = parse_scalar_filter(context, view, filter).await?;
    let mut complete = true;
    let transformed = predicate.transform_down(|node| {
        let Expr::ScalarSubquery(subquery) = &node else {
            return Ok(Transformed::no(node));
        };
        let rendered = match datafusion::sql::unparser::plan_to_sql(&subquery.subquery) {
            Ok(ast) => ast.to_string(),
            Err(_) => {
                complete = false;
                return Ok(Transformed::no(node));
            }
        };
        let index = scalar
            .values
            .iter()
            .position(|spec| spec.sql == rendered)
            .or_else(|| (scalar.values.len() == 1).then_some(0));
        let Some(index) = index else {
            complete = false;
            return Ok(Transformed::no(node));
        };
        let Some(literal) =
            row_scalar_literal_expr(&scalar.values[index], &values[index])
        else {
            complete = false;
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(literal))
    });
    let Ok(transformed) = transformed else {
        return Ok(None);
    };
    if !complete {
        return Ok(None);
    }
    Ok(Some(transformed.data))
}

/// Bind a maintained scalar value as a typed literal expression of the
/// subquery's SQL result type, preserving exact integers/decimals and typed
/// SQL NULL.
fn row_scalar_literal_expr(
    spec: &RowScalarValueSpec,
    value: &ScalarValue,
) -> Option<Expr> {
    let result_type = (!spec.result.is_empty())
        .then(|| decode_data_type(&spec.result).ok())
        .flatten();
    let literal = match (value.is_null(), &result_type) {
        (true, Some(data_type)) => ScalarValue::try_from(data_type).ok()?,
        (true, None) => value.clone(),
        (false, Some(data_type)) if value.data_type() != *data_type => {
            value.cast_to(data_type).ok()?
        }
        (false, _) => value.clone(),
    };
    Some(Expr::Literal(literal, None))
}

/// Render a maintained typed scalar value as a SQL literal of the subquery's
/// result type, so a rewritten filter compares in the same type as the
/// subquery without lossy DOUBLE conversion.
fn row_scalar_sql_literal(
    spec: &RowScalarValueSpec,
    value: &ScalarValue,
) -> Option<String> {
    if value.is_null() {
        return None;
    }
    let result_type = (!spec.result.is_empty())
        .then(|| decode_data_type(&spec.result).ok())
        .flatten();
    Some(match value {
        ScalarValue::Int64(Some(value)) => format!("CAST({value} AS BIGINT)"),
        ScalarValue::Int32(Some(value)) => format!("CAST({value} AS INT)"),
        ScalarValue::Float64(Some(value)) => format!("CAST({value} AS DOUBLE)"),
        ScalarValue::Float32(Some(value)) => format!("CAST({value} AS FLOAT)"),
        ScalarValue::Decimal128(Some(_), precision, scale) => {
            format!("CAST({value} AS DECIMAL({precision},{scale}))")
        }
        _ => match result_type {
            Some(DataType::Decimal128(precision, scale)) => {
                format!("CAST({value} AS DECIMAL({precision},{scale}))")
            }
            Some(DataType::Float64) => format!("CAST({value} AS DOUBLE)"),
            _ => return None,
        },
    })
}

/// The SQL predicate selecting the MV rows that fail the new scalar bounds.
/// A shrinking scalar change can only retract rows in this set; `None` falls
/// back to re-evaluating every MV row.  The MV may only be scanned when every
/// column the bound reads is projected unchanged under the same name.
fn row_scalar_failure_sql(
    view: &RowView,
    values: Option<&[ScalarValue]>,
) -> Option<String> {
    let (Some(scalar), Some(values)) = (&view.scalar, values) else {
        return None;
    };
    if scalar.values.is_empty() || scalar.values.len() != values.len() {
        return None;
    }
    let mut clauses = Vec::with_capacity(scalar.values.len());
    for (spec, value) in scalar.values.iter().zip(values) {
        let comparison = spec.comparison.as_ref()?;
        if value.is_null() {
            return None;
        }
        if comparison.columns.iter().any(|column| {
            !comparison.unchanged_columns.contains(column)
                || view.mv.schema.field_with_name(column).is_err()
        }) {
            return None;
        }
        let literal = row_scalar_sql_literal(spec, value)?;
        clauses.push(format!(
            "NOT (({}) {} {literal})",
            comparison.expr, comparison.operator
        ));
    }
    Some(
        clauses
            .iter()
            .map(|clause| format!("({clause})"))
            .collect::<Vec<_>>()
            .join(" OR "),
    )
}

/// Plan a row filter that contains scalar subqueries.
///
/// The source is registered under a temporary name so the subquery tables
/// resolve through the session; the predicate's relation qualifiers are then
/// stripped, because the frames it is applied to are unnamed.
async fn parse_scalar_filter(
    context: &SessionContext,
    view: &RowView,
    filter: &str,
) -> Result<Expr> {
    let provider: Arc<dyn datafusion::catalog::TableProvider> =
        Arc::new(datafusion::datasource::memory::MemTable::try_new(
            view.source.schema.clone(),
            vec![vec![]],
        )?);
    let _ = context.deregister_table(ROW_FILTER_SOURCE);
    context
        .register_table(ROW_FILTER_SOURCE, provider)
        .map_err(|error| report!("invalid filter {filter:?}: {error}"))?;
    let sql = format!("select * from {ROW_FILTER_SOURCE} where ({filter})");
    let plan = context
        .state()
        .create_logical_plan(&sql)
        .await
        .map_err(|error| report!("invalid filter {filter:?}: {error}"))?;
    let mut predicate = None;
    plan.apply(|node| {
        if let LogicalPlan::Filter(filter) = node
            && predicate.is_none()
        {
            predicate = Some(filter.predicate.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|error| report!("invalid filter {filter:?}: {error}"))?;
    let predicate =
        predicate.ok_or_else(|| report!("invalid filter {filter:?}: no predicate"))?;
    predicate
        .transform_down(|node| match node {
            Expr::Column(column) if column.relation.is_some() => Ok(Transformed::yes(
                Expr::Column(Column::from_name(column.name.clone())),
            )),
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
        .map_err(|error| report!("invalid filter {filter:?}: {error}"))
}

/// ` and (<filter>)`, to append to an existing WHERE clause.
fn filter_clause(filter: Option<&str>) -> String {
    filter
        .map(|filter| format!(" and ({filter})"))
        .unwrap_or_default()
}

/// ` where (<filter>)`, for a query that has no other predicate.
fn filter_where(filter: Option<&str>) -> String {
    filter
        .map(|filter| format!(" where ({filter})"))
        .unwrap_or_default()
}

impl IvmRuntime {
    /// Build a runtime with the caller's DataFusion session and IVM options.
    ///
    /// The config is installed process-wide for the refresh helpers; creating
    /// a second runtime replaces it.  Build it from an existing
    /// [`SessionContext`] with [`IvmRuntimeConfig::from_session`] so refreshes
    /// share that session's memory pool and spill manager.
    pub fn new(
        client: MetaDataClient,
        metadata: IvmMetadata,
        config: crate::config::IvmRuntimeConfig,
    ) -> Self {
        crate::config::install(config);
        Self {
            client,
            metadata,
            view_rows: Mutex::new(HashMap::new()),
            semi_anti_right_keys: Mutex::new(SemiAntiRightKeyCache::default()),
            mirror_sync: Mutex::new(HashMap::new()),
        }
    }

    /// Build the runtime from the `LAKESOUL_PG_*` configuration and the
    /// default session/options.
    pub async fn from_env() -> Result<Self> {
        Self::from_env_with_config(crate::config::IvmRuntimeConfig::default()).await
    }

    /// Build the runtime from the `LAKESOUL_PG_*` configuration with an
    /// explicit session and options.
    pub async fn from_env_with_config(
        config: crate::config::IvmRuntimeConfig,
    ) -> Result<Self> {
        Ok(Self::new(
            MetaDataClient::from_env().await?,
            IvmMetadata::from_env().await?,
            config,
        ))
    }

    /// Validate the target's IVM bookkeeping schema.  A missing `rowKinds`
    /// cannot be repaired: it is how the target represents retractions.
    /// A missing `__ivm_epoch` is added to the schema metadata and the target
    /// is rebuilt so its data gains the column.
    pub(crate) async fn ensure_target_epoch_column(
        &self,
        table: &IvmTable,
    ) -> Result<(IvmTable, bool)> {
        if table
            .schema
            .field_with_name(crate::table::IVM_ROW_KINDS_COLUMN)
            .is_err()
        {
            return Err(report!(
                "target table {} has no {} column; an IVM target must carry                  the LakeSoul CDC change column",
                table.table_name,
                crate::table::IVM_ROW_KINDS_COLUMN
            ));
        }
        match table.ensure_epoch_column(&self.client).await? {
            Some(updated) => Ok((updated, true)),
            None => Ok((table.clone(), false)),
        }
    }

    /// The underlying LakeSoul metadata client.
    pub fn client(&self) -> &MetaDataClient {
        &self.client
    }

    /// Reject a user table that carries `partition.ttl`.
    ///
    /// The Flink clean job drops a whole partition when its TTL expires. That
    /// is not a changelog event, so an incremental view would keep the rows
    /// of the dropped source partition. IVM therefore requires the default
    /// retention for user-visible sources and targets. IVM-created internal
    /// tables are skipped: a later property added to one of them is treated
    /// as unsupported rather than as a reason to fail every statement.
    pub(crate) async fn ensure_default_retention(
        &self,
        table: &IvmTable,
        skip_internal: bool,
    ) -> Result<()> {
        let Some(info) = self
            .client
            .get_table_info_by_table_id(&table.table_id)
            .await?
        else {
            return Ok(());
        };
        let properties: serde_json::Value =
            serde_json::from_str(&info.properties).unwrap_or_default();
        if skip_internal
            && properties
                .get("lakesoul.ivm.internal")
                .and_then(|value| value.as_str())
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            return Ok(());
        }
        if let Some(ttl) = properties.get("partition.ttl") {
            return Err(report!(
                "table `{}.{}` has partition.ttl={ttl}; IVM requires the default \
                 retention. Remove partition.ttl before creating or refreshing \
                 this view.",
                table.namespace,
                table.table_name
            ));
        }
        Ok(())
    }

    /// The `ivm` schema access layer.
    pub fn metadata(&self) -> &IvmMetadata {
        &self.metadata
    }

    /// The shared right-key cache used by plain SEMI/ANTI views.
    pub(crate) fn semi_anti_right_key_cache(&self) -> &Mutex<SemiAntiRightKeyCache> {
        &self.semi_anti_right_keys
    }

    /// Verify that the `ivm` metadata schema is installed.
    pub async fn init_schema(&self) -> Result<()> {
        self.metadata.init_schema().await
    }

    /// Create an internal LakeSoul table managed by the runtime.
    pub async fn create_table(&self, options: IvmTableOptions) -> Result<IvmTable> {
        create_ivm_table(&self.client, options).await
    }

    /// Compact a table through the streaming provider instead of collecting
    /// its entire current state in the driver.
    ///
    /// This is used by the pilot source loader: loading appends bounded
    /// batches, so source tables accumulate many small files even though the
    /// loaded snapshot is logically compactable.  The reader and writer share
    /// the process-wide LakeSoulIO runtime and the writer still enforces its
    /// normal memory/file bounds.
    pub async fn compact_table_streaming(&self, table: &IvmTable) -> Result<Vec<String>> {
        // `IvmTable::compact` reads the current state as partitioned streams and
        // writes through the rolling writer; keep this name for the pilot/tool
        // entry point.
        table.compact(&self.client).await
    }

    /// Open an existing table by name.
    pub async fn open_table(
        &self,
        table_name: &str,
        namespace: &str,
    ) -> Result<IvmTable> {
        let info = self
            .client
            .get_table_info_by_table_name(table_name, namespace)
            .await?
            .ok_or_else(|| {
                rootcause::report!("table {namespace}.{table_name} not found")
            })?;
        IvmTable::from_table_info(&info)
    }

    /// Open an existing table by id.
    pub async fn open_table_by_id(&self, table_id: &str) -> Result<IvmTable> {
        let info = self
            .client
            .get_table_info_by_table_id(table_id)
            .await?
            .ok_or_else(|| rootcause::report!("table {table_id} not found"))?;
        IvmTable::from_table_info(&info)
    }

    /// Open the tables of a spec and build the typed view it describes.
    async fn spec_view(&self, spec: &ViewSpec) -> Result<SpecView> {
        Ok(match spec {
            ViewSpec::SumCount {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                count_column,
                aggregate_filter,
                filter,
                having,
                average,
            } => SpecView::SumCount(SumCountView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                count_column: count_column.clone(),
                aggregate_filter: aggregate_filter.clone(),
                filter: filter.clone(),
                having: having.clone(),
                average: *average,
            }),
            ViewSpec::GroupingSets {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                groupings,
                value_column,
                value_expr,
                count_column,
                aggregate_filter,
                average,
                grouping_columns,
                aggregates,
                filter,
                having,
            } => SpecView::GroupingSets(GroupingSetsView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                groupings: groupings.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                count_column: count_column.clone(),
                aggregate_filter: aggregate_filter.clone(),
                average: *average,
                grouping_columns: grouping_columns.clone(),
                aggregates: aggregates
                    .iter()
                    .map(|aggregate| {
                        Ok((
                            aggregate.call.clone(),
                            aggregate.column.clone(),
                            decode_data_type(&aggregate.result)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::MultiAgg {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                aggregates,
                filter,
                having,
                having_lookup,
                state_table_id,
                mv_state,
            } => SpecView::MultiAgg(MultiAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                aggregates: aggregates
                    .iter()
                    .map(|aggregate| {
                        Ok((
                            aggregate.call.clone(),
                            aggregate.column.clone(),
                            decode_data_type(&aggregate.result)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                filter: filter.clone(),
                having: having.clone(),
                having_lookup: match having_lookup {
                    Some(lookup) => Some(HavingLookup {
                        table: self.open_table_by_id(&lookup.table_id).await?,
                        aggregate: lookup.aggregate.clone(),
                        join_keys: lookup.join_keys.clone(),
                        right_keys: lookup.right_keys.clone(),
                        column: lookup.column.clone(),
                        filter: lookup.filter.clone(),
                        decreasing: lookup.decreasing,
                    }),
                    None => None,
                },
                state: match state_table_id {
                    Some(id) => Some(self.open_table_by_id(id).await?),
                    None => None,
                },
                mv_state: *mv_state,
            }),
            ViewSpec::MultiJoin {
                view_id,
                mv_table_id,
                sources,
                keys,
                columns,
                conditions,
                pair_filters,
                null_safe,
            } => {
                let mut tables = Vec::with_capacity(sources.len());
                for source in sources {
                    tables.push(self.open_table_by_id(&source.table_id).await?);
                }
                SpecView::MultiJoin(MultiJoinView {
                    view_id: view_id.clone(),
                    sources: tables,
                    filters: sources.iter().map(|source| source.filter.clone()).collect(),
                    mv: self.open_table_by_id(mv_table_id).await?,
                    keys: keys.clone(),
                    columns: columns.clone(),
                    conditions: conditions.clone(),
                    pair_filters: pair_filters.clone(),
                    null_safe: *null_safe,
                })
            }
            ViewSpec::Join {
                view_id,
                left_table_id,
                right_table_id,
                output_table_id,
                join_keys,
                right_keys,
                key_exprs,
                left_value,
                right_value,
                output_columns,
                payload_names: _,
                left_filter,
                right_filter,
                pair_filter,
                state_table_id,
                null_safe,
            } => SpecView::Join(JoinView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                output: self.open_table_by_id(output_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                key_exprs: key_exprs.clone(),
                left_value: left_value.clone(),
                right_value: right_value.clone(),
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                pair_filter: pair_filter.clone(),
                state: match state_table_id {
                    Some(id) => Some(self.open_table_by_id(id).await?),
                    None => None,
                },
                null_safe: *null_safe,
            }),
            ViewSpec::MultiLookupJoin {
                view_id,
                left_table_id,
                mv_table_id,
                join_keys,
                rights,
                output_columns,
            } => {
                let mut opened = Vec::with_capacity(rights.len());
                for right in rights {
                    opened.push((
                        self.open_table_by_id(&right.table_id).await?,
                        right.filter.clone(),
                    ));
                }
                SpecView::MultiLookupJoin(MultiLookupJoinView {
                    view_id: view_id.clone(),
                    left: self.open_table_by_id(left_table_id).await?,
                    rights: opened,
                    mv: self.open_table_by_id(mv_table_id).await?,
                    join_keys: join_keys.clone(),
                    output_columns: output_columns.clone(),
                })
            }
            ViewSpec::ExternalJoin {
                view_id,
                left_table_id,
                external,
                output_table_id,
                join_keys,
                right_keys,
                key_exprs,
                output_columns,
                left_filter,
                right_filter,
                unique,
            } => SpecView::ExternalJoin(ExternalJoinView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                external: external.clone(),
                output: self.open_table_by_id(output_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                key_exprs: key_exprs.clone(),
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                unique: *unique,
            }),
            ViewSpec::LeftJoin {
                view_id,
                left_table_id,
                right_table_id,
                output_table_id,
                join_keys,
                right_keys,
                key_exprs,
                left_value,
                right_value,
                output_columns,
                payload_names: _,
                left_filter,
                right_filter,
                null_safe,
                identity_column,
            } => SpecView::LeftJoin(LeftJoinView {
                identity_column: *identity_column,
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                output: self.open_table_by_id(output_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                key_exprs: key_exprs.clone(),
                left_value: left_value.clone(),
                right_value: right_value.clone(),
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                null_safe: *null_safe,
            }),
            ViewSpec::FullJoin {
                view_id,
                left_table_id,
                right_table_id,
                output_table_id,
                join_keys,
                right_keys,
                key_exprs,
                identity_column,
                left_value,
                right_value,
                output_columns,
                payload_names: _,
                left_filter,
                right_filter,
                null_safe,
            } => SpecView::FullJoin(FullJoinView {
                identity_column: *identity_column,
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                output: self.open_table_by_id(output_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                key_exprs: key_exprs.clone(),
                left_value: left_value.clone(),
                right_value: right_value.clone(),
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                null_safe: *null_safe,
            }),
            ViewSpec::LookupJoin {
                view_id,
                left_table_id,
                right_table_id,
                output_table_id,
                join_keys,
                right_keys,
                key_exprs,
                left_filter,
                right_filter,
                left_value,
                right_value,
                output_columns,
                payload_names: _,
                state_table_id,
            } => SpecView::LookupJoin(LookupJoinView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                output: self.open_table_by_id(output_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                key_exprs: key_exprs.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                left_value: left_value.clone(),
                right_value: right_value.clone(),
                output_columns: output_columns.clone(),
                state: match state_table_id {
                    Some(id) => Some(self.open_table_by_id(id).await?),
                    None => None,
                },
            }),
            ViewSpec::CrossJoin {
                view_id,
                left_table_id,
                right_table_id,
                output_table_id,
                left_value,
                right_value,
                output_columns,
                payload_names: _,
                left_filter,
                right_filter,
                pair_filter,
            } => SpecView::CrossJoin(CrossJoinView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                output: self.open_table_by_id(output_table_id).await?,
                left_value: left_value.clone(),
                right_value: right_value.clone(),
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                pair_filter: pair_filter.clone(),
            }),
            ViewSpec::MinMax {
                view_id,
                source_table_id,
                mv_table_id,
                state_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                min_max,
                filter,
                having,
            } => SpecView::MinMax(MinMaxView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                state: self.open_table_by_id(state_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                min_max: *min_max,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::DistinctAgg {
                view_id,
                source_table_id,
                mv_table_id,
                state_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_columns,
                agg,
                filter,
                having,
            } => SpecView::DistinctAgg(DistinctAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                state: self.open_table_by_id(state_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_columns: value_columns.clone(),
                agg: *agg,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::Variance {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                statistic,
                filter,
                having,
            } => SpecView::Variance(VarianceView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                statistic: *statistic,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::Median {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                filter,
                having,
            } => SpecView::Median(MedianView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::BoolAgg {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                bool_agg,
                filter,
                having,
            } => SpecView::BoolAgg(BoolAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                kind: *bool_agg,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::ApproxDistinct {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                filter,
                having,
            } => SpecView::ApproxDistinct(ApproxDistinctView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::ApproxPercentile {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                percentile,
                filter,
                having,
            } => SpecView::ApproxPercentile(ApproxPercentileView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                percentile: percentile.clone(),
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::ComputedAgg {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                function,
                arguments,
                percentile,
                column,
                result,
                filter,
                having,
            } => SpecView::ComputedAgg(ComputedAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                function: function.clone(),
                arguments: arguments.clone(),
                percentile: percentile.clone(),
                column: column.clone(),
                result: *result,
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::StringAgg {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                delimiter,
                order_by,
                filter,
                having,
            } => SpecView::StringAgg(StringAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                delimiter: delimiter.clone(),
                order_by: order_by.clone(),
                filter: filter.clone(),
                having: having.clone(),
            }),
            ViewSpec::ArrayAgg {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                group_exprs,
                value_column,
                value_expr,
                order_by,
                filter,
            } => SpecView::ArrayAgg(ArrayAggView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                group_exprs: group_exprs.clone(),
                value_column: value_column.clone(),
                value_expr: value_expr.clone(),
                order_by: order_by.clone(),
                filter: filter.clone(),
            }),
            ViewSpec::Window {
                view_id,
                source_table_id,
                mv_table_id,
                partition_keys,
                order_keys,
                order_by,
                columns,
                payload_columns,
                filter,
            } => SpecView::Window(WindowView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                partition_keys: partition_keys.clone(),
                order_keys: order_keys.clone(),
                order_by: order_by.clone(),
                columns: columns.clone(),
                payload_columns: payload_columns.clone(),
                filter: filter.clone(),
            }),
            ViewSpec::SemiAnti {
                view_id,
                left_table_id,
                right_table_id,
                mv_table_id,
                join_keys,
                conditions,
                output_columns,
                anti,
                left_filter,
                right_filter,
                null_safe,
                count_mode,
                right_aggregate,
                right_keys,
                match_predicate,
            } => SpecView::SemiAnti(SemiAntiView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                join_keys: join_keys.clone(),
                conditions: conditions.clone(),
                output_columns: output_columns.clone(),
                anti: *anti,
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                null_safe: *null_safe,
                count_mode: *count_mode,
                right_aggregate: right_aggregate.clone(),
                right_keys: right_keys.clone(),
                match_predicate: match_predicate.clone(),
            }),
            ViewSpec::LookupChain {
                view_id,
                sources,
                steps,
                output_columns,
                mv_table_id,
                null_safe,
            } => {
                let mut opened = Vec::with_capacity(sources.len());
                for source in sources {
                    opened.push((
                        self.open_table_by_id(&source.table_id).await?,
                        source.filter.clone(),
                    ));
                }
                SpecView::LookupChain(LookupChainView {
                    view_id: view_id.clone(),
                    sources: opened,
                    steps: steps.clone(),
                    output_columns: output_columns.clone(),
                    mv: self.open_table_by_id(mv_table_id).await?,
                    null_safe: *null_safe,
                })
            }
            ViewSpec::LeftAggregate {
                view_id,
                left_table_id,
                right_table_id,
                mv_table_id,
                join_keys,
                right_keys,
                right_aggregate,
                aggregate_column,
                count_zero,
                output_columns,
                left_filter,
                right_filter,
                output_exprs,
            } => SpecView::LeftAggregate(LeftAggregateView {
                view_id: view_id.clone(),
                left: self.open_table_by_id(left_table_id).await?,
                right: self.open_table_by_id(right_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                join_keys: join_keys.clone(),
                right_keys: right_keys.clone(),
                right_aggregate: right_aggregate.clone(),
                aggregate_column: aggregate_column.clone(),
                count_zero: *count_zero,
                output_columns: output_columns.clone(),
                left_filter: left_filter.clone(),
                right_filter: right_filter.clone(),
                output_exprs: output_exprs
                    .iter()
                    .map(|output| {
                        Ok((
                            output.call.clone(),
                            output.column.clone(),
                            decode_data_type(&output.result)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
            }),
            ViewSpec::Row {
                view_id,
                source_table_id,
                mv_table_id,
                output_columns,
                output_exprs,
                filter,
                scalar,
            } => {
                let scalar = match scalar {
                    Some(spec) => {
                        let mut tables = Vec::with_capacity(spec.tables.len());
                        for table in &spec.tables {
                            tables.push((
                                table.name.clone(),
                                self.open_table_by_id(&table.table_id).await?,
                            ));
                        }
                        Some(RowScalarView {
                            tables,
                            values: spec.values.clone(),
                        })
                    }
                    None => None,
                };
                SpecView::Row(RowView {
                    view_id: view_id.clone(),
                    source: self.open_table_by_id(source_table_id).await?,
                    mv: self.open_table_by_id(mv_table_id).await?,
                    output_columns: output_columns.clone(),
                    output_exprs: output_exprs.clone(),
                    filter: filter.clone(),
                    scalar,
                })
            }
            ViewSpec::FanOut {
                view_id,
                source_table_id,
                mv_table_id,
                payload_columns,
                element_fields,
                udf,
                source_column,
                filter,
            } => SpecView::FanOut(FanOutView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                payload_columns: payload_columns.clone(),
                element_fields: element_fields
                    .iter()
                    .map(|field| {
                        Ok((field.name.clone(), decode_data_type(&field.result)?))
                    })
                    .collect::<Result<Vec<_>>>()?,
                udf: udf.clone(),
                source_column: source_column.clone(),
                filter: filter.clone(),
            }),
            ViewSpec::UnionAll {
                view_id,
                sources,
                mv_table_id,
                source_column,
            } => {
                let mut opened = Vec::with_capacity(sources.len());
                for source in sources {
                    opened.push(UnionSource {
                        table: self.open_table_by_id(&source.table_id).await?,
                        filter: source.filter.clone(),
                        columns: source.columns.clone(),
                        exprs: source.exprs.clone(),
                    });
                }
                SpecView::UnionAll(UnionAllView {
                    view_id: view_id.clone(),
                    sources: opened,
                    mv: self.open_table_by_id(mv_table_id).await?,
                    source_column: source_column.clone(),
                })
            }
            ViewSpec::UnionDistinct {
                view_id,
                sources,
                mv_table_id,
            } => {
                let mut opened = Vec::with_capacity(sources.len());
                for source in sources {
                    opened.push(UnionSource {
                        table: self.open_table_by_id(&source.table_id).await?,
                        filter: source.filter.clone(),
                        columns: source.columns.clone(),
                        exprs: source.exprs.clone(),
                    });
                }
                SpecView::UnionDistinct(UnionDistinctView {
                    view_id: view_id.clone(),
                    sources: opened,
                    mv: self.open_table_by_id(mv_table_id).await?,
                })
            }
            ViewSpec::MultiWindow {
                view_id,
                source_table_id,
                mv_table_id,
                windows,
                payload_columns,
                filter,
            } => SpecView::MultiWindow(MultiWindowView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                windows: windows.clone(),
                payload_columns: payload_columns.clone(),
                filter: filter.clone(),
            }),
            ViewSpec::TopK {
                view_id,
                source_table_id,
                mv_table_id,
                group_keys,
                order_keys,
                order_by,
                output_columns,
                output_exprs,
                limit,
                offset,
                filter,
            } => SpecView::TopK(TopKView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                mv: self.open_table_by_id(mv_table_id).await?,
                group_keys: group_keys.clone(),
                order_keys: order_keys.clone(),
                order_by: order_by.clone(),
                output_columns: output_columns.clone(),
                output_exprs: output_exprs.clone(),
                limit: *limit,
                offset: *offset,
                filter: filter.clone(),
            }),
            ViewSpec::Fallback {
                view_id,
                statement,
                tables,
                reason,
                partition_scope,
                mv_table_id,
            } => {
                let mut opened = Vec::with_capacity(tables.len());
                for table_id in tables {
                    opened.push(self.open_table_by_id(table_id).await?);
                }
                SpecView::Fallback(FallbackView {
                    view_id: view_id.clone(),
                    statement: statement.clone(),
                    tables: opened,
                    reason: reason.clone(),
                    partition_scope: partition_scope.clone(),
                    mv: self.open_table_by_id(mv_table_id).await?,
                })
            }
            ViewSpec::Sink {
                view_id,
                source_table_id,
                mv_table_id,
                columns,
                primary_keys,
                range_partition_columns,
                source_definition,
                source_generation,
            } => SpecView::Sink(SinkView {
                view_id: view_id.clone(),
                source: self.open_table_by_id(source_table_id).await?,
                target: self.open_table_by_id(mv_table_id).await?,
                columns: columns.clone(),
                primary_keys: primary_keys.clone(),
                range_partition_columns: range_partition_columns.clone(),
                source_definition: source_definition.clone(),
                source_generation: *source_generation,
            }),
        })
    }

    /// A Tier-1 view must not read a Tier-2 fallback: the fallback rewrites its
    /// whole MV, so a downstream incremental refresh cannot see the rows its
    /// truncate removed.  A fallback view itself may read other fallbacks.
    async fn ensure_incremental_upstreams(&self, spec: &ViewSpec) -> Result<()> {
        if matches!(spec, ViewSpec::Fallback { .. }) {
            return Ok(());
        }
        for table_id in spec.source_table_ids() {
            let Some(value) = self.metadata.get_view_spec(&table_id).await? else {
                continue;
            };
            let upstream: ViewSpec = serde_json::from_value(value)?;
            if matches!(upstream, ViewSpec::Fallback { .. }) {
                return Err(report!(
                    "view {} reads the fallback view {table_id}: a Tier-2 fallback \
                     rewrites its materialized view, so a downstream incremental \
                     view cannot track what it removed",
                    spec.view_id()
                ));
            }
        }
        Ok(())
    }

    /// The current source lag of a view.
    ///
    /// For every source partition this is the gap between the latest committed
    /// partition timestamp and the cursor the view has consumed.  A partition
    /// without a cursor is counted from its latest commit as well.  The result
    /// is the largest gap across all sources and partitions; a world without
    /// source data reports zero.
    pub async fn view_source_lag(&self, view_id: &str) -> Result<Option<i64>> {
        let Some(value) = self.metadata.get_view_spec(view_id).await? else {
            return Ok(None);
        };
        let spec: ViewSpec = serde_json::from_value(value)?;
        self.source_lag_for_spec(&spec).await
    }

    async fn source_lag_for_spec(&self, spec: &ViewSpec) -> Result<Option<i64>> {
        let cursors = self.metadata.list_cursors(spec.view_id()).await?;
        let now = crate::now_ms();
        let mut saw_partition = false;
        let mut lag = 0i64;
        for source_id in spec.source_table_ids() {
            let partitions = match self.client.get_all_partition_info(&source_id).await {
                Ok(partitions) => partitions,
                Err(_) => continue,
            };
            for partition in partitions {
                if partition.timestamp <= 0 {
                    continue;
                }
                saw_partition = true;
                let consumed = cursors.iter().find(|cursor| {
                    cursor.source_table_id == source_id
                        && cursor.partition_desc == partition.partition_desc
                });
                let gap = match consumed {
                    Some(cursor) => partition
                        .timestamp
                        .saturating_sub(cursor.last_timestamp)
                        .max(0),
                    // A new partition has no cursor yet: its freshness is the
                    // age of the commit that created/last changed it.
                    None => now.saturating_sub(partition.timestamp).max(0),
                };
                lag = lag.max(gap);
            }
        }
        Ok(saw_partition.then_some(lag))
    }

    /// Record the freshness fields of one attempt.  Storage failures are
    /// logged, not propagated: observability must not fail a refresh.
    async fn record_freshness(
        &self,
        spec: &ViewSpec,
        action: &str,
        started: std::time::Instant,
        io: &crate::observability::RefreshIo,
        success: bool,
    ) {
        let lag = if success {
            self.source_lag_for_spec(spec).await.ok().flatten()
        } else {
            None
        };
        if let Err(error) = self
            .metadata
            .record_view_refresh(
                spec.view_id(),
                action,
                started.elapsed().as_millis() as u64,
                lag,
                io.rows_scanned(),
                io.rows_written(),
                success,
            )
            .await
        {
            tracing::warn!(
                view_id = %spec.view_id(),
                %error,
                "could not record view freshness"
            );
        }
        crate::observability::record_view_health(spec.kind(), lag, success);
    }

    /// Refresh a view from its persisted [`ViewSpec`], opening every table by
    pub fn refresh_spec<'a>(
        &'a self,
        spec: &'a ViewSpec,
    ) -> BoxFuture<'a, Result<Option<i64>>> {
        let future: BoxFuture<'a, Result<Option<i64>>> =
            Box::pin(self.refresh_spec_impl(spec));
        future
    }

    async fn refresh_spec_impl(&self, spec: &ViewSpec) -> Result<Option<i64>> {
        self.ensure_incremental_upstreams(spec).await?;
        let kind = spec.kind();
        let started = std::time::Instant::now();
        tracing::debug!(
            kind,
            view_id = %spec.view_id(),
            mv_table_id = %spec.mv_table_id(),
            sources = ?spec.source_table_ids(),
            "view refresh started"
        );
        let scope = TargetWrite::begin(
            &self.client,
            &self.metadata,
            spec.view_id(),
            spec.mv_table_id(),
            false,
        )
        .await?;
        let (result, io) = crate::observability::scope_refresh_io(
            kind,
            CURRENT_REFRESH_EPOCH.scope(
                Arc::new(AtomicI64::new(-1)),
                COMMIT_PLAN.scope(
                    Arc::new(Mutex::new(None)),
                    TARGET_WRITE.scope(Arc::new(Mutex::new(scope)), async {
                        match self.spec_view(spec).await {
                            Ok(SpecView::SumCount(view)) => {
                                self.refresh_sum_count(&view).await
                            }
                            Ok(SpecView::Variance(view)) => {
                                self.refresh_variance(&view).await
                            }
                            Ok(SpecView::Median(view)) => {
                                self.refresh_median(&view).await
                            }
                            Ok(SpecView::BoolAgg(view)) => {
                                self.refresh_bool_agg(&view).await
                            }
                            Ok(SpecView::ApproxDistinct(view)) => {
                                self.refresh_approx_distinct(&view).await
                            }
                            Ok(SpecView::ApproxPercentile(view)) => {
                                self.refresh_approx_percentile(&view).await
                            }
                            Ok(SpecView::ComputedAgg(view)) => {
                                self.refresh_computed_agg(&view).await
                            }
                            Ok(SpecView::StringAgg(view)) => {
                                self.refresh_string_agg(&view).await
                            }
                            Ok(SpecView::ArrayAgg(view)) => {
                                self.refresh_array_agg(&view).await
                            }
                            Ok(SpecView::Join(view)) => self.refresh_join(&view).await,
                            Ok(SpecView::MultiJoin(view)) => {
                                self.refresh_multi_join(&view).await
                            }
                            Ok(SpecView::MultiAgg(view)) => {
                                self.refresh_multi_agg(&view).await
                            }
                            Ok(SpecView::LookupJoin(view)) => {
                                self.refresh_lookup_join(&view).await
                            }
                            Ok(SpecView::MultiLookupJoin(view)) => {
                                self.refresh_multi_lookup_join(&view).await
                            }
                            Ok(SpecView::ExternalJoin(view)) => {
                                self.refresh_external_join(&view).await
                            }
                            Ok(SpecView::LeftJoin(view)) => {
                                self.refresh_left_join(&view).await
                            }
                            Ok(SpecView::FullJoin(view)) => {
                                self.refresh_full_join(&view).await
                            }
                            Ok(SpecView::CrossJoin(view)) => {
                                self.refresh_cross_join(&view).await
                            }
                            Ok(SpecView::MinMax(view)) => {
                                self.refresh_min_max(&view).await
                            }
                            Ok(SpecView::DistinctAgg(view)) => {
                                self.refresh_distinct_agg(&view).await
                            }
                            Ok(SpecView::Window(view)) => {
                                self.refresh_window(&view).await
                            }
                            Ok(SpecView::SemiAnti(view)) => {
                                self.refresh_semi_anti(&view).await
                            }
                            Ok(SpecView::LeftAggregate(view)) => {
                                self.refresh_left_aggregate(&view).await
                            }
                            Ok(SpecView::LookupChain(view)) => {
                                self.refresh_lookup_chain(&view).await
                            }
                            Ok(SpecView::GroupingSets(view)) => {
                                self.refresh_grouping_sets(&view).await
                            }
                            Ok(SpecView::Row(view)) => self.refresh_row(&view).await,
                            Ok(SpecView::FanOut(view)) => {
                                self.refresh_fanout(&view).await
                            }
                            Ok(SpecView::UnionAll(view)) => {
                                self.refresh_union_all(&view).await
                            }
                            Ok(SpecView::UnionDistinct(view)) => {
                                self.refresh_union_distinct(&view).await
                            }
                            Ok(SpecView::TopK(view)) => self.refresh_top_k(&view).await,
                            Ok(SpecView::MultiWindow(view)) => {
                                self.refresh_multi_window(&view).await
                            }
                            Ok(SpecView::Fallback(view)) => {
                                self.refresh_fallback(&view).await
                            }
                            Ok(SpecView::Sink(view)) => self.refresh_sink(&view).await,
                            Err(error) => Err(error),
                        }
                    }),
                ),
            ),
        )
        .await;
        crate::observability::record_refresh(
            kind,
            matches!(result, Ok(Some(_))),
            started.elapsed(),
        );
        tracing::debug!(
            kind,
            view_id = %spec.view_id(),
            applied = matches!(result, Ok(Some(_))),
            elapsed_ms = started.elapsed().as_millis() as u64,
            full_scan = io.full_scans() > 0,
            full_scans = io.full_scans(),
            full_scan_tables = ?io.full_scan_tables(),
            files_read = io.files_read(),
            rows_scanned = io.rows_scanned(),
            rows_written = io.rows_written(),
            lookup_ms = io.lookup_ms(),
            lookup_calls = io.lookup_calls(),
            write_ms = io.write_ms(),
            write_calls = io.write_calls(),
            "view refresh finished"
        );
        let action = match &result {
            Ok(Some(_)) if kind == "fallback" => "fallback",
            Ok(Some(_)) => "incremental",
            Ok(None) => "noop",
            Err(_) => "error",
        };
        self.record_freshness(spec, action, started, &io, result.is_ok())
            .await;
        result
    }

    /// Rebuild a view from its persisted [`ViewSpec`]: the full source state is
    /// recomputed, the MV is replaced and the cursors are reset to the current
    /// source versions.
    pub fn rebuild_spec<'a>(&'a self, spec: &'a ViewSpec) -> BoxFuture<'a, Result<i64>> {
        let future: BoxFuture<'a, Result<i64>> = Box::pin(self.rebuild_spec_impl(spec));
        future
    }

    async fn rebuild_spec_impl(&self, spec: &ViewSpec) -> Result<i64> {
        self.ensure_incremental_upstreams(spec).await?;
        let kind = spec.kind();
        let started = std::time::Instant::now();
        let scope = TargetWrite::begin(
            &self.client,
            &self.metadata,
            spec.view_id(),
            spec.mv_table_id(),
            false,
        )
        .await?;
        let (result, io) = crate::observability::scope_refresh_io(
            kind,
            TARGET_WRITE.scope(Arc::new(Mutex::new(scope)), async {
                match self.spec_view(spec).await {
                    Ok(SpecView::SumCount(view)) => self.rebuild_sum_count(&view).await,
                    Ok(SpecView::Variance(view)) => self.rebuild_variance(&view).await,
                    Ok(SpecView::Median(view)) => self.rebuild_median(&view).await,
                    Ok(SpecView::BoolAgg(view)) => self.rebuild_bool_agg(&view).await,
                    Ok(SpecView::ApproxDistinct(view)) => {
                        self.rebuild_approx_distinct(&view).await
                    }
                    Ok(SpecView::ApproxPercentile(view)) => {
                        self.rebuild_approx_percentile(&view).await
                    }
                    Ok(SpecView::ComputedAgg(view)) => {
                        self.rebuild_computed_agg(&view).await
                    }
                    Ok(SpecView::StringAgg(view)) => self.rebuild_string_agg(&view).await,
                    Ok(SpecView::ArrayAgg(view)) => self.rebuild_array_agg(&view).await,
                    Ok(SpecView::Join(view)) => self.rebuild_join(&view).await,
                    Ok(SpecView::MultiJoin(view)) => self.rebuild_multi_join(&view).await,
                    Ok(SpecView::MultiAgg(view)) => self.rebuild_multi_agg(&view).await,
                    Ok(SpecView::LookupJoin(view)) => {
                        self.rebuild_lookup_join(&view).await
                    }
                    Ok(SpecView::MultiLookupJoin(view)) => {
                        self.rebuild_multi_lookup_join(&view).await
                    }
                    Ok(SpecView::ExternalJoin(view)) => {
                        self.rebuild_external_join(&view).await
                    }
                    Ok(SpecView::LeftJoin(view)) => self.rebuild_left_join(&view).await,
                    Ok(SpecView::FullJoin(view)) => self.rebuild_full_join(&view).await,
                    Ok(SpecView::CrossJoin(view)) => self.rebuild_cross_join(&view).await,
                    Ok(SpecView::MinMax(view)) => self.rebuild_min_max(&view).await,
                    Ok(SpecView::DistinctAgg(view)) => {
                        self.rebuild_distinct_agg(&view).await
                    }
                    Ok(SpecView::Window(view)) => self.rebuild_window(&view).await,
                    Ok(SpecView::SemiAnti(view)) => self.rebuild_semi_anti(&view).await,
                    Ok(SpecView::LeftAggregate(view)) => {
                        self.rebuild_left_aggregate(&view).await
                    }
                    Ok(SpecView::LookupChain(view)) => {
                        self.rebuild_lookup_chain(&view).await
                    }
                    Ok(SpecView::GroupingSets(view)) => {
                        self.rebuild_grouping_sets(&view).await
                    }
                    Ok(SpecView::Row(view)) => self.rebuild_row(&view).await,
                    Ok(SpecView::FanOut(view)) => self.rebuild_fanout(&view).await,
                    Ok(SpecView::UnionAll(view)) => self.rebuild_union_all(&view).await,
                    Ok(SpecView::UnionDistinct(view)) => {
                        self.rebuild_union_distinct(&view).await
                    }
                    Ok(SpecView::TopK(view)) => self.rebuild_top_k(&view).await,
                    Ok(SpecView::MultiWindow(view)) => {
                        self.rebuild_multi_window(&view).await
                    }
                    Ok(SpecView::Fallback(view)) => self.rebuild_fallback(&view).await,
                    Ok(SpecView::Sink(view)) => self.rebuild_sink(&view).await,
                    Err(error) => Err(error),
                }
            }),
        )
        .await;
        tracing::debug!(
            kind,
            view_id = %spec.view_id(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            full_scan = io.full_scans() > 0,
            full_scans = io.full_scans(),
            full_scan_tables = ?io.full_scan_tables(),
            files_read = io.files_read(),
            rows_scanned = io.rows_scanned(),
            rows_written = io.rows_written(),
            lookup_ms = io.lookup_ms(),
            lookup_calls = io.lookup_calls(),
            write_ms = io.write_ms(),
            write_calls = io.write_calls(),
            "view rebuild finished"
        );
        if result.is_ok() {
            crate::observability::record_rebuild(kind, started.elapsed());
        }
        self.record_freshness(spec, "rebuild", started, &io, result.is_ok())
            .await;
        result
    }

    /// Refresh a spec whose materialized view is the user-visible target.
    /// The target's rebuilds publish one atomic replacement version; internal
    /// derived/state tables keep the append-visible path.
    pub(crate) async fn refresh_spec_target(
        &self,
        spec: &ViewSpec,
        target_table_id: &str,
    ) -> Result<Option<i64>> {
        ATOMIC_TARGET
            .scope(target_table_id.to_string(), self.refresh_spec(spec))
            .await
    }

    /// Rebuild a spec whose materialized view is the user-visible target.
    pub(crate) async fn rebuild_spec_target(
        &self,
        spec: &ViewSpec,
        target_table_id: &str,
    ) -> Result<i64> {
        ATOMIC_TARGET
            .scope(target_table_id.to_string(), self.rebuild_spec(spec))
            .await
    }

    /// The internal tables registered for a view (see `ivm.states`).
    pub async fn list_states(&self, view_id: &str) -> Result<Vec<StateTable>> {
        self.metadata.list_states(view_id).await
    }

    /// A DataFusion provider over the current state of an internal table.
    /// A provider that returns the raw merge-on-read state, keeping the CDC
    /// tombstone rows; the regular [`IvmRuntime::table_provider`] hides them.
    pub fn table_provider_raw(&self, table: &IvmTable) -> IvmTableProvider {
        IvmTableProvider::raw(table.clone(), self.client.clone())
    }

    pub fn table_provider(&self, table: &IvmTable) -> IvmTableProvider {
        IvmTableProvider::current(table.clone(), self.client.clone())
    }

    /// A DataFusion provider over the state of an internal table as of
    /// `as_of_ms`.
    pub fn table_provider_as_of(
        &self,
        table: &IvmTable,
        as_of_ms: i64,
    ) -> IvmTableProvider {
        IvmTableProvider::as_of(table.clone(), self.client.clone(), as_of_ms)
    }

    /// A DataFusion provider pinned to the partition versions of an epoch.
    pub fn table_provider_at_versions(
        &self,
        table: &IvmTable,
        versions: Vec<PartitionVersion>,
    ) -> IvmTableProvider {
        IvmTableProvider::at_versions(table.clone(), self.client.clone(), versions)
    }

    /// A DataFusion provider pinned to a committed epoch.
    pub fn table_provider_at_epoch(
        &self,
        table: &IvmTable,
        record: &EpochRecord,
    ) -> IvmTableProvider {
        self.table_provider_at_versions(table, record.mv_versions.clone())
    }

    /// A provider over file groups the caller already resolved from metadata.
    pub(crate) fn table_provider_groups(
        &self,
        table: &IvmTable,
        groups: Vec<PartitionFiles>,
    ) -> IvmTableProvider {
        IvmTableProvider::groups(table.clone(), self.client.clone(), groups)
    }

    /// A provider over explicit delta groups without merge-on-read.
    pub(crate) fn table_provider_unmerged_groups(
        &self,
        table: &IvmTable,
        groups: Vec<PartitionFiles>,
    ) -> IvmTableProvider {
        IvmTableProvider::unmerged_groups(table.clone(), self.client.clone(), groups)
    }

    /// A lazy frame over the current logical state.  Execution streams the
    /// LakeSoul reader; no batch is materialized until the query runs.
    pub(crate) fn current_table_frame(
        &self,
        context: &SessionContext,
        table: &IvmTable,
    ) -> Result<DataFrame> {
        crate::observability::note_full_scan(&table.table_name);
        Ok(context.read_table(Arc::new(self.table_provider(table)))?)
    }

    /// A lazy frame over explicit file groups (merge-on-read).
    pub(crate) fn groups_table_frame(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        groups: Vec<PartitionFiles>,
    ) -> Result<DataFrame> {
        Ok(context.read_table(Arc::new(self.table_provider_groups(table, groups)))?)
    }

    /// A lazy frame over the current state restricted to range partitions.
    pub(crate) async fn current_table_frame_filtered_partitions(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        filters: Vec<Expr>,
        partitions: &[(String, Vec<String>)],
    ) -> Result<DataFrame> {
        let groups = table
            .current_groups_for_partitions(&self.client, partitions)
            .await?;
        apply_filters(self.groups_table_frame(context, table, groups)?, filters)
    }

    /// The range-partition values touched by a source window.
    ///
    /// A refresh only needs the source/state rows of the partitions whose
    /// changelog it is consuming.  The descriptors come from the source, so a
    /// state table whose range columns have the same names and order can reuse
    /// them directly.  Any descriptor that does not parse for `columns`
    /// disables pruning: reading an extra partition is safe, dropping one is
    /// not.
    fn changed_partition_restriction(
        &self,
        window: &SourceWindow,
        columns: &[String],
    ) -> Option<Vec<(String, Vec<String>)>> {
        if columns.is_empty() {
            return None;
        }
        let mut values: HashMap<String, BTreeSet<String>> = HashMap::new();
        let mut saw_partition = false;
        for descriptor in window
            .added_files
            .iter()
            .map(|group| group.partition_desc.as_str())
            .chain(window.before_versions.keys().map(String::as_str))
        {
            let parsed = parse_partition_values(descriptor, columns)?;
            saw_partition = true;
            for (column, value) in columns.iter().zip(parsed) {
                values.entry(column.clone()).or_default().insert(value);
            }
        }
        if !saw_partition {
            return None;
        }
        Some(
            columns
                .iter()
                .filter_map(|column| {
                    values
                        .get(column)
                        .map(|values| (column.clone(), values.iter().cloned().collect()))
                })
                .collect(),
        )
    }

    /// A lazy frame over explicit delta groups, keeping delete+insert rows.
    pub(crate) fn unmerged_groups_table_frame(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        groups: Vec<PartitionFiles>,
    ) -> Result<DataFrame> {
        Ok(context
            .read_table(Arc::new(self.table_provider_unmerged_groups(table, groups)))?)
    }

    /// A lazy frame over the state before a refresh window.
    pub(crate) async fn before_window_table_frame(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        before: &std::collections::HashMap<String, Option<i64>>,
    ) -> Result<DataFrame> {
        let groups = table.before_window_groups(&self.client, before).await?;
        self.groups_table_frame(context, table, groups)
    }

    /// A lazy frame over the partition versions of an epoch.
    pub(crate) fn at_versions_table_frame(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        versions: Vec<PartitionVersion>,
    ) -> Result<DataFrame> {
        Ok(context
            .read_table(Arc::new(self.table_provider_at_versions(table, versions)))?)
    }

    /// Register or update a consumer watermark (see `EPOCH.md` §9).
    pub async fn register_consumer(
        &self,
        view_id: &str,
        consumer_id: &str,
        last_epoch: i64,
    ) -> Result<()> {
        self.metadata
            .upsert_consumer(view_id, consumer_id, last_epoch)
            .await
    }

    /// Remove a consumer.
    pub async fn delete_consumer(&self, view_id: &str, consumer_id: &str) -> Result<()> {
        self.metadata.delete_consumer(view_id, consumer_id).await
    }

    /// The consumers of a view.
    pub async fn list_consumers(&self, view_id: &str) -> Result<Vec<Consumer>> {
        self.metadata.list_consumers(view_id).await
    }

    /// The oldest epoch the view's consumers still need.
    pub async fn consumer_watermark(&self, view_id: &str) -> Result<Option<i64>> {
        self.metadata.consumer_watermark(view_id).await
    }

    /// Garbage collect committed epochs below the watermark minus `grace`.
    pub async fn gc_epochs(&self, view_id: &str, grace: i64) -> Result<u64> {
        self.metadata.gc_epochs(view_id, grace).await
    }

    /// Bind the view's internal tables in `ivm.states` before persisting the
    /// spec, so a conflicting state table fails without changing the view row.
    async fn register_state_tables(
        &self,
        view_id: &str,
        tables: &[(StateRole, &IvmTable)],
    ) -> Result<()> {
        for (role, table) in tables {
            // The target is user-visible and must not be dropped by a TTL
            // while the view is incremental. Check it only when the view is
            // first registered; a property added later is ignored. Internal
            // state tables are skipped; their layout is owned by IVM.
            if *role == StateRole::Mv
                && self.metadata.get_view_spec(view_id).await?.is_none()
            {
                self.ensure_default_retention(table, true).await?;
            }
            self.metadata.register_state(view_id, *role, table).await?;
        }
        Ok(())
    }

    /// The read side of an epoch: the MV state pinned to the partition
    /// versions the epoch produced.
    pub async fn view_state_at_epoch(
        &self,
        output: &IvmTable,
        record: &EpochRecord,
    ) -> Result<Vec<RecordBatch>> {
        output
            .read_at_versions(&self.client, &record.mv_versions)
            .await
    }

    /// The latest committed epoch of the current generation, if any.
    pub async fn latest_epoch(&self, view_id: &str) -> Result<Option<EpochRecord>> {
        let generation = self.metadata.view_generation(view_id).await?;
        self.metadata
            .latest_committed_epoch(view_id, generation)
            .await
    }

    /// Read the full current state of a source and the cursors / source ranges
    /// that represent it (a rebuild baseline).
    async fn source_baseline(&self, source: &IvmTable) -> Result<SourceBaseline> {
        let meta = self.source_baseline_meta(source).await?;
        Ok(SourceBaseline {
            groups: meta.groups,
            cursors: meta.cursors,
            to_versions: meta.to_versions,
        })
    }

    /// The source baseline restricted to the partitions a constant filter can
    /// match.  Cursors and versions still cover every partition, so future
    /// windows start from the same boundary.
    async fn source_baseline_for_filter(
        &self,
        source: &IvmTable,
        filter: Option<&str>,
    ) -> Result<SourceBaseline> {
        let mut baseline = self.source_baseline(source).await?;
        if let Some(predicate) = Self::filter_partition_predicate(source, filter) {
            baseline.groups.retain(|group| {
                predicate.matches(&group.partition_desc, &source.range_partition_columns)
                    != Some(false)
            });
        }
        Ok(baseline)
    }

    async fn source_baseline_meta(
        &self,
        source: &IvmTable,
    ) -> Result<SourceBaselineMeta> {
        let mut groups = Vec::new();
        let mut cursors = Vec::new();
        let mut to_versions = Vec::new();
        for partition in self.client.get_all_partition_info(&source.table_id).await? {
            let files = self
                .client
                .get_data_file_infos_of_single_partition(&partition)
                .await?;
            if !files.is_empty() {
                groups.push(PartitionFiles::from_infos(
                    partition.partition_desc.clone(),
                    files,
                ));
            }
            cursors.push(Cursor {
                source_table_id: source.table_id.clone(),
                partition_desc: partition.partition_desc.clone(),
                last_version: i64::from(partition.version),
                last_timestamp: partition.timestamp,
            });
            to_versions.push(SourceVersionRange {
                source_table_id: source.table_id.clone(),
                partition_desc: partition.partition_desc.clone(),
                from_version: -1,
                to_version: i64::from(partition.version),
            });
        }
        Ok(SourceBaselineMeta {
            groups,
            cursors,
            to_versions,
        })
    }

    /// Whether a refresh failed in a way that requires a rebuild: a dropped
    /// source partition, a source window that needs a snapshot, or a cursor
    /// window that no longer aligns with the committed history.
    pub(crate) fn rebuild_required(error: &rootcause::Report) -> bool {
        error.attachments().iter().any(|attachment| {
            attachment.downcast_inner::<PartitionDropped>().is_some()
                || attachment.downcast_inner::<RebuildRequired>().is_some()
        })
    }

    /// Remove the rows of dropped source partitions from a view whose keys
    /// carry the partition columns.
    ///
    /// A dropped source partition removes its rows from every view, and the
    /// file-level window cannot retract them; the caller otherwise rebuilds.
    /// When the view's group keys carry all of the source's range partition
    /// columns, the affected output rows are exactly the MV rows matching the
    /// partition values: they are retracted under their own epoch and the
    /// partition's cursor is dropped, so the partition may be recreated later
    /// without stale state.  Views whose keys do not carry the partition
    /// columns return `None` and are rebuilt.
    pub async fn cleanup_dropped_partitions(
        &self,
        spec: &ViewSpec,
        error: &rootcause::Report,
    ) -> Result<Option<i64>> {
        let Some(dropped) = error
            .attachments()
            .iter()
            .find_map(|attachment| attachment.downcast_inner::<PartitionDropped>())
            .cloned()
        else {
            return Ok(None);
        };
        // A partition local fallback view carries the partition column from
        // its one partitioned source, so the dropped partition's rows are
        // exactly the MV rows of that partition.
        if matches!(spec, ViewSpec::Fallback { .. }) {
            let view = match self.spec_view(spec).await? {
                SpecView::Fallback(view) => view,
                _ => return Ok(None),
            };
            return self
                .cleanup_dropped_fallback_partitions(&view, &dropped)
                .await;
        }
        let Ok(SpecView::SumCount(view)) = self.spec_view(spec).await else {
            return Ok(None);
        };
        let partitions = view.source.range_partition_columns.clone();
        if dropped.source_table_id != view.source.table_id
            || partitions.is_empty()
            || view.group_keys.is_empty()
            || !partitions
                .iter()
                .all(|column| view.group_keys.contains(column))
            || !partitions
                .iter()
                .all(|column| view.mv.schema.field_with_name(column).is_ok())
        {
            return Ok(None);
        }
        let mut predicate_parts = Vec::new();
        let mut identity = Vec::new();
        let mut cursors = Vec::new();
        for (partition, to_version, to_timestamp) in &dropped.partitions {
            let Some(values) = parse_partition_values(partition, &partitions) else {
                return Ok(None);
            };
            let parts = partitions
                .iter()
                .zip(values)
                .map(|(column, value)| {
                    format!("{} = {}", quote_ident(column), sql_literal(&value))
                })
                .collect::<Vec<_>>();
            predicate_parts.push(format!("({})", parts.join(" and ")));
            identity.push((view.source.table_id.clone(), partition.clone(), 0, 0));
            cursors.push(Cursor {
                source_table_id: view.source.table_id.clone(),
                partition_desc: partition.clone(),
                last_version: *to_version,
                last_timestamp: *to_timestamp,
            });
        }
        self.register_view(&view).await?;
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => return Ok(Some(epoch)),
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let context = refresh_session();
        context.register_table("mv", Arc::new(self.table_provider(&view.mv)))?;
        let sql =
            sum_count_cleanup_delete_sql(&view, &predicate_parts.join(" or "), epoch);
        let frame = context.sql(&sql).await?;
        let commit_ids = view
            .mv
            .append_stream(&self.client, frame.execute_stream().await?)
            .await?;
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        // The cursor advances past the deletion: the partition is not reported
        // again, and a partition recreated later starts above it.
        self.advance_cursors(&view.view_id, cursors).await?;
        Ok(Some(epoch))
    }

    /// Validate that a derived outer-join spec can encode its row identity:
    /// both sides' primary keys must be encodable (a struct recurses, a list
    /// or map key is rejected before the step is created).
    pub(crate) async fn validate_identity_keys(&self, spec: &ViewSpec) -> Result<()> {
        let (left_table_id, right_table_id) = match spec {
            ViewSpec::LeftJoin {
                left_table_id,
                right_table_id,
                ..
            }
            | ViewSpec::FullJoin {
                left_table_id,
                right_table_id,
                ..
            } => (left_table_id.clone(), right_table_id.clone()),
            _ => return Ok(()),
        };
        let left = self.open_table_by_id(&left_table_id).await?;
        let right = self.open_table_by_id(&right_table_id).await?;
        self::joins::validate_identity_keys(&left, &right)
    }

    /// Read the changelog window of every partition of a source.
    /// A condition on one range-partition column extracted from a view filter.
    fn filter_partition_predicate(
        source: &IvmTable,
        filter: Option<&str>,
    ) -> Option<PartitionPredicate> {
        let filter = filter?;
        if source.range_partition_columns.is_empty() {
            return None;
        }
        let context = refresh_session();
        let expression = parse_filter(&context, &source.schema, filter).ok()?;
        let mut predicate = PartitionPredicate::default();
        Self::collect_partition_conditions(&expression, source, &mut predicate);
        (!predicate.conditions.is_empty()).then_some(predicate)
    }

    fn collect_partition_conditions(
        expression: &Expr,
        source: &IvmTable,
        predicate: &mut PartitionPredicate,
    ) {
        match expression {
            Expr::BinaryExpr(binary) if binary.op == Operator::And => {
                Self::collect_partition_conditions(&binary.left, source, predicate);
                Self::collect_partition_conditions(&binary.right, source, predicate);
            }
            Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
                if let Some((column, literal)) = Self::partition_column_literal(binary)
                    && source.range_partition_columns.contains(&column.name)
                {
                    predicate.conditions.push(PartitionCondition::In {
                        column: column.name.clone(),
                        values: [lakesoul_io::helpers::format_scalar_value(literal)]
                            .into_iter()
                            .collect(),
                    });
                }
            }
            Expr::InList(list) if !list.negated => {
                let Expr::Column(column) = list.expr.as_ref() else {
                    return;
                };
                if !source.range_partition_columns.contains(&column.name) {
                    return;
                }
                let mut values = std::collections::BTreeSet::new();
                for item in &list.list {
                    let Some(literal) = Self::partition_literal(item) else {
                        // A non-literal item makes a partial IN unsound.
                        return;
                    };
                    values.insert(lakesoul_io::helpers::format_scalar_value(literal));
                }
                if !values.is_empty() {
                    predicate.conditions.push(PartitionCondition::In {
                        column: column.name.clone(),
                        values,
                    });
                }
            }
            Expr::BinaryExpr(binary)
                if matches!(
                    binary.op,
                    Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
                ) =>
            {
                if let Some((column, literal)) = Self::partition_column_literal(binary) {
                    Self::push_partition_comparison(
                        source, predicate, column, literal, binary.op,
                    );
                }
            }
            Expr::Between(between) if !between.negated => {
                let Expr::Column(column) = between.expr.as_ref() else {
                    return;
                };
                let (Some(low), Some(high)) = (
                    Self::partition_literal(&between.low),
                    Self::partition_literal(&between.high),
                ) else {
                    return;
                };
                Self::push_partition_comparison(
                    source,
                    predicate,
                    column,
                    low,
                    Operator::GtEq,
                );
                Self::push_partition_comparison(
                    source,
                    predicate,
                    column,
                    high,
                    Operator::LtEq,
                );
            }
            _ => {}
        }
    }

    fn push_partition_comparison(
        source: &IvmTable,
        predicate: &mut PartitionPredicate,
        column: &Column,
        literal: &ScalarValue,
        op: Operator,
    ) {
        if !source.range_partition_columns.contains(&column.name) {
            return;
        }
        let Ok(field) = source.schema.field_with_name(&column.name) else {
            return;
        };
        let value = lakesoul_io::helpers::format_scalar_value(literal);
        let number = match field.data_type() {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => match value.parse::<i128>() {
                Ok(number) => Some(number),
                Err(_) => return,
            },
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _) => None,
            _ => return,
        };
        predicate.conditions.push(PartitionCondition::Cmp {
            column: column.name.clone(),
            op,
            value,
            number,
        });
    }

    fn partition_column_literal(
        binary: &datafusion::logical_expr::BinaryExpr,
    ) -> Option<(&Column, &ScalarValue)> {
        match (&*binary.left, &*binary.right) {
            (Expr::Column(column), other) => {
                Self::partition_literal(other).map(|literal| (column, literal))
            }
            (other, Expr::Column(column)) => {
                Self::partition_literal(other).map(|literal| (column, literal))
            }
            _ => None,
        }
    }

    fn partition_literal(expression: &Expr) -> Option<&ScalarValue> {
        match expression {
            Expr::Literal(literal, _) => Some(literal),
            Expr::Cast(cast) => Self::partition_literal(&cast.expr),
            _ => None,
        }
    }

    /// Collect the source window and drop the changed partitions a constant
    /// filter excludes.  Skipped partitions still advance their cursors; they
    /// cannot affect this view.
    async fn collect_source_window_for_filter(
        &self,
        view_id: &str,
        source: &IvmTable,
        filter: Option<&str>,
    ) -> Result<SourceWindow> {
        let mut window = self.collect_source_window(view_id, source).await?;
        let Some(predicate) = Self::filter_partition_predicate(source, filter) else {
            return Ok(window);
        };
        let columns = &source.range_partition_columns;
        let keep = |desc: &str| predicate.matches(desc, columns) != Some(false);
        window
            .added_files
            .retain(|group| keep(&group.partition_desc));
        window.before_versions.retain(|desc, _| keep(desc));
        window.identity.retain(|(_, desc, _, _)| keep(desc));
        if window.added_files.is_empty() && !window.cursors.is_empty() && !window.barrier
        {
            self.advance_cursors(view_id, window.cursors.clone())
                .await?;
        }
        Ok(window)
    }

    async fn collect_source_window(
        &self,
        view_id: &str,
        source: &IvmTable,
    ) -> Result<SourceWindow> {
        let cursors = self
            .metadata
            .list_cursors(view_id)
            .await?
            .into_iter()
            .filter(|cursor| cursor.source_table_id == source.table_id)
            .map(|cursor| (cursor.partition_desc.clone(), cursor))
            .collect::<HashMap<String, Cursor>>();
        // A pending epoch is a barrier: a retry must reconstruct exactly the
        // window of that attempt, not fold in source commits that arrived
        // while it was pending.  Rebuild epochs are not incremental windows
        // and are left to the executor.
        let generation = self.metadata.view_generation(view_id).await?;
        let pending = self
            .metadata
            .list_pending_epochs(view_id, generation)
            .await?;
        let barrier = pending
            .iter()
            .find(|record| !record.window_key.starts_with("rebuild:"));
        let pending_ranges = barrier
            .map(|record| {
                record
                    .to_versions
                    .iter()
                    .filter(|range| range.source_table_id == source.table_id)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if barrier.is_some() && pending_ranges.is_empty() {
            // This source contributed nothing to the pending window.
            return Ok(SourceWindow {
                added_files: Vec::new(),
                cursors: Vec::new(),
                identity: Vec::new(),
                before_versions: HashMap::new(),
                barrier: true,
            });
        }
        let from_versions = match barrier {
            Some(_) => pending_ranges
                .iter()
                .map(|range| (range.partition_desc.clone(), range.from_version))
                .collect::<HashMap<String, i64>>(),
            None => cursors
                .iter()
                .map(|(desc, cursor)| (desc.clone(), cursor.last_version))
                .collect::<HashMap<String, i64>>(),
        };
        for range in &pending_ranges {
            let cursor_version = cursors
                .get(&range.partition_desc)
                .map(|cursor| cursor.last_version)
                .unwrap_or(-1);
            if cursor_version != range.from_version {
                return Err(report!(
                    "view {view_id} pending window for source {} partition {} starts at version {}, \
                     but the cursor is at {cursor_version}",
                    source.table_id,
                    range.partition_desc,
                    range.from_version
                )
                .attach(RebuildRequired));
            }
        }
        let window = match barrier {
            Some(_) => {
                let to_versions = pending_ranges
                    .iter()
                    .map(|range| (range.partition_desc.clone(), range.to_version))
                    .collect::<HashMap<String, i64>>();
                let window = self
                    .client
                    .get_table_changelog_up_to(
                        &source.table_id,
                        &from_versions,
                        &to_versions,
                    )
                    .await?;
                let returned = window
                    .partitions
                    .iter()
                    .map(|partition| {
                        (partition.partition_desc.as_str(), partition.to_version)
                    })
                    .collect::<HashMap<_, _>>();
                for range in &pending_ranges {
                    if returned.get(range.partition_desc.as_str()).copied()
                        != Some(range.to_version)
                    {
                        return Err(report!(
                            "view {view_id} cannot reconstruct the pending window for source {} \
                             partition {} at version {}",
                            source.table_id,
                            range.partition_desc,
                            range.to_version
                        )
                        .attach(RebuildRequired));
                    }
                }
                window
            }
            None => {
                self.client
                    .get_table_changelog(&source.table_id, &from_versions)
                    .await?
            }
        };
        let mut added_files = Vec::new();
        let mut new_cursors = Vec::new();
        let mut identity = Vec::new();
        // Seed the before state from every cursor, not just the partitions this
        // window touched. A timestamp-based boundary could pick up a version
        // whose transaction started before the cursor but committed after the
        // window was computed (partition_info.timestamp is now(), the
        // transaction start). Explicit versions cannot be retroactively
        // reordered.
        let mut before_versions: HashMap<String, Option<i64>> = cursors
            .iter()
            .map(|(desc, cursor)| (desc.clone(), Some(cursor.last_version)))
            .collect();
        let mut dropped = Vec::new();
        for partition in window.partitions {
            let last_version = cursors
                .get(&partition.partition_desc)
                .map(|cursor| cursor.last_version)
                .unwrap_or(-1);
            if partition.requires_rebuild {
                return Err(report!(
                    "view {view_id} source partition {} requires a rebuild",
                    partition.partition_desc
                )
                .attach(RebuildRequired));
            }
            // A dropped partition must remove its rows from the view, which
            // the file-level window cannot express: the caller removes them
            // through the partition's keys or rebuilds.
            if partition.partition_deleted {
                dropped.push((
                    partition.partition_desc.clone(),
                    partition.to_version,
                    partition.to_timestamp,
                ));
                continue;
            }
            if partition.to_version <= last_version {
                continue;
            }

            let total_bytes = partition
                .added_files
                .iter()
                .filter(|file| file.size > 0)
                .map(|file| file.size as u64)
                .sum();
            added_files.push(PartitionFiles {
                partition_desc: partition.partition_desc.clone(),
                files: partition
                    .added_files
                    .iter()
                    .map(|file| file.path.clone())
                    .collect(),
                total_bytes,
            });
            before_versions.insert(
                partition.partition_desc.clone(),
                cursors
                    .get(&partition.partition_desc)
                    .map(|cursor| cursor.last_version),
            );
            identity.push((
                source.table_id.clone(),
                partition.partition_desc.clone(),
                last_version,
                partition.to_version,
            ));
            new_cursors.push(Cursor {
                source_table_id: source.table_id.clone(),
                partition_desc: partition.partition_desc.clone(),
                last_version: partition.to_version,
                last_timestamp: partition.to_timestamp,
            });
        }

        if !dropped.is_empty() {
            return Err(report!(
                "view {view_id} source partitions [{}] of table {} were dropped",
                dropped
                    .iter()
                    .map(|(desc, _, _)| desc.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                source.table_name
            )
            .attach(PartitionDropped {
                source_table_id: source.table_id.clone(),
                partitions: dropped,
            }));
        }

        // A compaction commit advances the partition version without adding
        // changelog rows.  It must not create a refresh epoch: advance the
        // cursors so the next window starts after the compaction.  A pending
        // barrier is excluded because its exact window still has to be
        // replayed.
        if barrier.is_none() {
            added_files.retain(|group| !group.files.is_empty());
            if added_files.is_empty() && !new_cursors.is_empty() {
                self.advance_cursors(view_id, new_cursors).await?;
                return Ok(SourceWindow {
                    added_files: Vec::new(),
                    cursors: Vec::new(),
                    identity: Vec::new(),
                    before_versions: HashMap::new(),
                    barrier: false,
                });
            }
        }

        Ok(SourceWindow {
            added_files,
            cursors: new_cursors,
            identity,
            before_versions,
            barrier: barrier.is_some(),
        })
    }

    /// Gate a refresh window through `ivm.epochs`.
    ///
    /// Returns [`WindowStart::Apply`] when the window still has to be applied,
    /// [`WindowStart::AlreadyApplied`] when a previous attempt (or an earlier
    /// replay) already wrote it. A pending row whose MV versions moved past
    /// `mv_versions_before` is the crash case "data written, epoch not marked";
    /// the window is then marked committed without touching the data.
    ///
    /// The window must start where the last committed window ended, otherwise
    /// the recomputed window would overlap applied history (a cursor rewind
    /// that is not aligned with a previous window boundary) and a rebuild is
    /// required.
    /// Commit the target files a previous coordinator staged but did not
    /// publish.  Entries whose files are already visible in the target are
    /// treated as committed; LakeSoul commits a batch atomically, so a crash
    /// cannot leave a partial entry.
    async fn resume_commit_plan(&self, record: &EpochRecord) -> Result<CommitPlan> {
        // Recovery commits are not new staged writes; keep them out of any
        // plan context left over from another attempt on this task.
        let _ = COMMIT_PLAN.try_with(|slot| {
            *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        });
        let mut plan = record.commit_plan.clone();
        for entry in record.commit_plan.entries.iter() {
            if entry.committed {
                continue;
            }
            let table = self.open_table_by_id(&entry.table_id).await?;
            let current = table.current_files(&self.client).await?;
            let all_visible = entry
                .files
                .iter()
                .all(|file| current.iter().any(|path| path == &file.path));
            if all_visible {
                plan.mark_visible(&entry.id);
            } else {
                let commit_ids = table
                    .commit_files(&self.client, entry.files.clone())
                    .await?;
                plan.mark_committed(&entry.id, commit_ids);
            }
            self.metadata
                .checkpoint_epoch_commit_plan(record, &plan)
                .await?;
        }
        Ok(plan)
    }

    fn install_commit_plan_context(&self, record: &EpochRecord, target_table_id: &str) {
        let _ = COMMIT_PLAN.try_with(|slot| {
            let mut slot = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = Some(CommitPlanContext {
                metadata: self.metadata.clone(),
                record: record.clone(),
                // An incomplete plan belongs to an attempt that did not
                // finish writing; re-applying the window stages new files,
                // so only the new attempt is journaled.
                plan: CommitPlan::default(),
                target_table_id: target_table_id.to_string(),
            });
        });
    }

    /// Whether replaying a window can rebuild this view's state in place.
    ///
    /// Every state writer is now idempotent for a replayed epoch: append-only
    /// state writes absolute delete/insert rows, and the multi-aggregate
    /// measure merge keeps a row already written at this epoch instead of
    /// adding its delta again.  A view without a persisted spec is treated
    /// conservatively: only its target can be replayed.
    async fn state_replay_is_safe(&self, view_id: &str) -> Result<bool> {
        if self.metadata.get_view_spec(view_id).await?.is_none() {
            let states = self.metadata.list_states(view_id).await?;
            return Ok(states.iter().all(|state| state.role == StateRole::Mv));
        }
        Ok(true)
    }

    /// Whether a pending epoch's pre-window state table lost data.
    ///
    /// Replaying one window can only repair the window itself; it cannot
    /// reconstruct the source-derived history of a state table that was
    /// truncated or dropped.  The epoch records the state partitions that
    /// existed before the window, so a missing partition or an empty file set
    /// is a reliable signal to rebuild instead of replaying.
    async fn pending_state_was_lost(&self, record: &EpochRecord) -> Result<bool> {
        for before in &record.state_versions_before {
            if before.versions.is_empty() {
                continue;
            }
            let partitions =
                match self.client.get_all_partition_info(&before.table_id).await {
                    Ok(partitions) => partitions,
                    // A dropped state table cannot be repaired by a window.
                    Err(_) => return Ok(true),
                };
            for version in &before.versions {
                let Some(partition) = partitions
                    .iter()
                    .find(|partition| partition.partition_desc == version.partition_desc)
                else {
                    return Ok(true);
                };
                if i64::from(partition.version) < version.version {
                    return Ok(true);
                }
                if self
                    .client
                    .get_data_files_of_single_partition(partition)
                    .await?
                    .is_empty()
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn begin_window(
        &self,
        view_id: &str,
        identity: &[(String, String, i64, i64)],
        output: &IvmTable,
    ) -> Result<WindowStart> {
        let window_key = window_key(identity);
        let to_versions = identity
            .iter()
            .map(
                |(source_table_id, partition_desc, from_version, to_version)| {
                    SourceVersionRange {
                        source_table_id: source_table_id.clone(),
                        partition_desc: partition_desc.clone(),
                        from_version: *from_version,
                        to_version: *to_version,
                    }
                },
            )
            .collect::<Vec<_>>();
        let mv_versions_before = output_partition_versions(&self.client, output).await?;
        let state_versions_before = self.state_versions(view_id).await?;

        let record = match self
            .metadata
            .begin_epoch_with_states(
                view_id,
                &window_key,
                &to_versions,
                &mv_versions_before,
                &state_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                return Ok(WindowStart::AlreadyApplied(record.epoch));
            }
            BeginEpoch::Created(record) => record,
            BeginEpoch::Pending(record) => {
                if record.commit_plan.complete {
                    let plan = self.resume_commit_plan(&record).await?;
                    if self.pending_state_was_lost(&record).await? {
                        return Err(report!(
                            "view {view_id} window {window_key} lost an auxiliary state table; \
                             a rebuild is required"
                        )
                        .attach(RebuildRequired));
                    }
                    let current = output_partition_versions(&self.client, output).await?;
                    let current_states = self.state_versions(view_id).await?;
                    let mut commit_ids = record.commit_ids.clone();
                    commit_ids.extend(plan.commit_ids());
                    self.metadata
                        .mark_epoch_committed_with_states(
                            &record,
                            &current,
                            &commit_ids,
                            &current_states,
                        )
                        .await?;
                    return Ok(WindowStart::AlreadyApplied(record.epoch));
                }
                if !record.commit_plan.is_empty() {
                    // The attempt crashed before its last write, but the
                    // files it already staged are valid: publish them so the
                    // pending-state checks below see the real state.  The
                    // window itself is still replayed or repaired.
                    self.resume_commit_plan(&record).await?;
                }
                if self.pending_state_was_lost(&record).await? {
                    return Err(report!(
                        "view {view_id} window {window_key} lost an auxiliary state table; \
                         a rebuild is required"
                    )
                    .attach(RebuildRequired));
                }
                let current = output_partition_versions(&self.client, output).await?;
                if current != record.mv_versions_before {
                    // A previous attempt wrote the MV but did not mark the
                    // epoch.  Check the auxiliary states as well: marking the
                    // epoch while a window/rank/join index is behind would
                    // make later keyed reads silently stale.
                    let current_states = self.state_versions(view_id).await?;
                    let state_incomplete = if !record.state_versions.is_empty() {
                        current_states != record.state_versions
                    } else {
                        // A crash before the checkpoint has no trustworthy
                        // after snapshot.  If this view already has state, do
                        // not guess: a rebuild is safer than accepting a
                        // partially written window index/rank/join state.
                        !record.state_versions_before.is_empty()
                            || !current_states.is_empty()
                    };
                    let mut commit_ids = record.commit_ids.clone();
                    let mut state_incomplete = state_incomplete;
                    if state_incomplete && !record.state_versions.is_empty() {
                        let (repair_ids, repaired_tables) =
                            self.repair_mirror_states(view_id, output).await?;
                        commit_ids.extend(repair_ids);
                        let repaired = self.state_versions(view_id).await?;
                        state_incomplete =
                            !record.state_versions.iter().all(|expected| {
                                repaired_tables.contains(&expected.table_id)
                                    || repaired.iter().any(|current| current == expected)
                            });
                    }
                    if state_incomplete {
                        if !self.state_replay_is_safe(view_id).await? {
                            return Err(report!(
                                "view {view_id} window {window_key} has a committed MV \
                                 but incomplete auxiliary state; a rebuild is required"
                            )
                            .attach(RebuildRequired));
                        }
                        // The MV is already published, so recompute the
                        // window again but suppress every target commit; the
                        // state writes are epoch-scoped and repair the missing
                        // state without duplicating output rows.
                        let scoped = TARGET_WRITE.try_with(|context| {
                            let mut guard = context
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            guard.skip_target = true;
                            #[cfg(debug_assertions)]
                            {
                                guard.recovery_target_id = Some(output.table_id.clone());
                                register_recovery_target(&output.table_id);
                            }
                        });
                        if scoped.is_err() {
                            return Err(report!(
                                "view {view_id} window {window_key} has a committed MV \
                                 but incomplete auxiliary state; a rebuild is required"
                            )
                            .attach(RebuildRequired));
                        }
                        return Ok(WindowStart::Apply(Box::new(record)));
                    }
                    self.mark_epoch_committed(&record, &current, &commit_ids)
                        .await?;
                    return Ok(WindowStart::AlreadyApplied(record.epoch));
                }
                record
            }
        };

        let max_to = self
            .metadata
            .max_committed_to_versions(view_id, record.generation)
            .await?;
        for range in &record.to_versions {
            let expected = max_to
                .get(&(range.source_table_id.clone(), range.partition_desc.clone()))
                .copied()
                .unwrap_or(-1);
            if range.from_version != expected {
                return Err(report!(
                    "view {view_id} window for source {} partition {} starts at version {}, \
                     but the last committed window ended at {expected}; a rebuild is required",
                    range.source_table_id,
                    range.partition_desc,
                    range.from_version
                )
                .attach(RebuildRequired));
            }
        }

        self.install_commit_plan_context(&record, &output.table_id);
        let _ = CURRENT_REFRESH_EPOCH.try_with(|epoch| {
            epoch.store(record.epoch, Ordering::Relaxed);
        });
        Ok(WindowStart::Apply(Box::new(record)))
    }

    async fn advance_cursors(&self, view_id: &str, cursors: Vec<Cursor>) -> Result<()> {
        for cursor in cursors {
            self.metadata
                .upsert_cursor(
                    view_id,
                    &cursor.source_table_id,
                    &cursor.partition_desc,
                    cursor.last_version,
                    cursor.last_timestamp,
                )
                .await?;
        }
        Ok(())
    }

    /// Join sources must be unpartitioned: the inclusion-exclusion terms use
    /// one as-of timestamp per side and a per-partition cursor mix would make
    /// the before-state inconsistent.
    async fn ensure_unpartitioned(&self, source: &IvmTable) -> Result<()> {
        for partition in self.client.get_all_partition_info(&source.table_id).await? {
            if partition.partition_desc != DEFAULT_PARTITION_DESC {
                return Err(report!(
                    "join source {} must not be range partitioned yet (partition {})",
                    source.table_name,
                    partition.partition_desc
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod type_encoding_tests {
    use super::*;

    fn round_trip(data_type: DataType) {
        let encoded = encode_data_type(&data_type).expect("the type encodes");
        let decoded = decode_data_type(&encoded).expect("the type decodes");
        assert_eq!(decoded, data_type, "round trip through {encoded:?}");
    }

    #[test]
    fn scalar_types_round_trip() {
        for data_type in [
            DataType::Boolean,
            DataType::Int64,
            DataType::Float64,
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::BinaryView,
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            DataType::Timestamp(TimeUnit::Second, None),
            DataType::Decimal128(20, 2),
            DataType::Decimal256(40, 4),
        ] {
            round_trip(data_type);
        }
    }

    #[test]
    fn nested_types_round_trip() {
        let list_of_struct = DataType::List(Arc::new(Field::new(
            "element",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Utf8, true),
            ])),
            true,
        )));
        round_trip(list_of_struct.clone());
        round_trip(DataType::LargeList(Arc::new(Field::new(
            "items",
            list_of_struct.clone(),
            false,
        ))));
        round_trip(DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Int32, true)),
            3,
        ));
        round_trip(DataType::Struct(Fields::from(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("tags", list_of_struct, true),
            Field::new(
                "scores",
                DataType::Struct(Fields::from(vec![Field::new(
                    "score",
                    DataType::Float64,
                    true,
                )])),
                true,
            ),
        ])));
        round_trip(DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, true),
                ])),
                false,
            )),
            false,
        ));
    }

    #[test]
    fn nested_names_with_delimiters_round_trip() {
        // Field names may contain the delimiters a compact form would use.
        round_trip(DataType::Struct(Fields::from(vec![Field::new(
            "a:b,c\"d",
            DataType::Int64,
            true,
        )])));
    }

    #[test]
    fn unsupported_types_reject_the_shape() {
        let error = encode_data_type(&DataType::Null).unwrap_err();
        assert!(
            error.to_string().contains("is not supported"),
            "unexpected error: {error}"
        );
        assert!(
            error.attachments().iter().any(|attachment| attachment
                .downcast_inner::<crate::sql::UnsupportedShape>()
                .is_some()),
            "the rejection must carry the unsupported-shape marker"
        );
    }

    #[test]
    fn invalid_encodings_are_rejected() {
        assert!(decode_data_type("no_such_type").is_err());
        assert!(decode_data_type("struct:[{]").is_err());
        assert!(decode_data_type("list:{\"name\":\"i\"}").is_err());
        assert!(decode_data_type("map:1:{}").is_err());
    }

    #[test]
    fn a_computed_group_key_may_shadow_a_source_column() {
        let schema = Schema::new(vec![
            Field::new("spec_name", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]);
        let fields = group_key_fields(
            &schema,
            &["spec_name".to_string()],
            &["CASE WHEN spec_name = 'a' THEN 'b' ELSE spec_name END".to_string()],
        )
        .unwrap();
        assert_eq!(fields[0].name(), "spec_name");
        assert_eq!(fields[0].data_type(), &DataType::Utf8);
    }

    #[test]
    fn a_strict_key_expression_over_not_null_columns_is_not_nullable() {
        let schema = Schema::new(vec![
            Field::new("d", DataType::Date32, false),
            Field::new("v", DataType::Int64, false),
        ]);
        let fields = group_key_fields(
            &schema,
            &["yr".to_string()],
            &["extract(year FROM d)".to_string()],
        )
        .unwrap();
        assert!(!fields[0].is_nullable(), "{fields:?}");

        // A nullable input keeps the key nullable.
        let schema = Schema::new(vec![
            Field::new("d", DataType::Date32, true),
            Field::new("v", DataType::Int64, false),
        ]);
        let fields = group_key_fields(
            &schema,
            &["yr".to_string()],
            &["extract(year FROM d)".to_string()],
        )
        .unwrap();
        assert!(fields[0].is_nullable(), "{fields:?}");

        // A CASE can produce NULL, so it stays nullable even over NOT NULL
        // inputs.
        let fields = group_key_fields(
            &schema,
            &["k".to_string()],
            &["CASE WHEN v > 0 THEN v END".to_string()],
        )
        .unwrap();
        assert!(fields[0].is_nullable(), "{fields:?}");
    }
}

#[cfg(test)]
mod template_session_tests {
    use arrow_array::Int64Array;

    use super::*;
    use crate::config::IvmRuntimeConfig;
    use crate::config::tests::doubling_udf;

    /// A view expression the embedder planned and IVM stored as SQL.
    const STORED: &str = "SELECT ivm_test_double(21) AS doubled";

    #[tokio::test]
    async fn a_template_session_resolves_the_embedders_functions() {
        let embedder = SessionContext::new();
        embedder.register_udf(doubling_udf());
        let session = template_session(IvmRuntimeConfig::from_session(&embedder));
        let batches = session.sql(STORED).await.unwrap().collect().await.unwrap();
        let doubled = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(doubled.values(), &[42]);

        // Without the embedder's functions the stored SQL does not plan.
        let bare =
            template_session(IvmRuntimeConfig::from_session(&SessionContext::new()));
        let error = bare.sql(STORED).await.expect_err(STORED);
        assert!(error.to_string().contains("ivm_test_double"), "{error}");
    }
}

#[cfg(test)]
mod parse_aggregate_columns_test {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};

    #[test]
    fn parse_aggregate_call_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Utf8, true),
            Field::new("k", DataType::Int64, false),
        ]));
        let context = refresh_session();
        let columns = filter_columns(
            &context,
            &schema,
            "string_agg(\"v\", ',' order by \"k\" desc nulls first)",
        )
        .unwrap();
        assert!(columns.contains(&"v".to_string()), "{columns:?}");
        assert!(columns.contains(&"k".to_string()), "{columns:?}");
    }
}

#[cfg(test)]
mod collapse_update_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use datafusion::datasource::memory::MemTable;
    use futures::StreamExt;
    use tempfile::tempdir;

    const EPOCH: i64 = 7;

    fn delta_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("g", DataType::Utf8, false),
            Field::new("sum_v", DataType::Int64, false),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]))
    }

    /// One update of key `b`: delete(5) followed by insert(20), in that order.
    async fn delta_frame(context: &SessionContext) -> DataFrame {
        let schema = delta_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["b", "b"])),
                Arc::new(Int64Array::from(vec![5, 20])),
                Arc::new(StringArray::from(vec!["delete", "insert"])),
                Arc::new(Int64Array::from(vec![EPOCH, EPOCH])),
            ],
        )
        .unwrap();
        let provider = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        context.register_table("delta", Arc::new(provider)).unwrap();
        context.sql("select * from delta").await.unwrap()
    }

    async fn rows_in_order(frame: DataFrame) -> Vec<(String, i64, String, i64)> {
        let mut stream = frame.execute_stream().await.unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let keys = batch
                .column(batch.schema().index_of("g").unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = batch
                .column(batch.schema().index_of("sum_v").unwrap())
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let kinds = batch
                .column(batch.schema().index_of(IVM_ROW_KINDS_COLUMN).unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let epochs = batch
                .column(batch.schema().index_of(IVM_EPOCH_COLUMN).unwrap())
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..keys.len() {
                rows.push((
                    keys.value(row).to_string(),
                    values.value(row),
                    kinds.value(row).to_string(),
                    epochs.value(row),
                ));
            }
        }
        rows
    }

    async fn create_mv(runtime: &IvmRuntime, dir: &tempfile::TempDir) -> IvmTable {
        let name = format!("ivm_collapse_{}", uuid::Uuid::new_v4().simple());
        runtime
            .create_table(
                IvmTableOptions::new(
                    name.clone(),
                    format!("file://{}", dir.path().join(name).display()),
                    delta_schema(),
                )
                .with_primary_keys(vec!["g".to_string()]),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_changelog_consumer_keeps_delete_before_insert() {
        let runtime = IvmRuntime::from_env().await.unwrap();
        runtime.init_schema().await.unwrap();
        let dir = tempdir().unwrap();
        let mv = create_mv(&runtime, &dir).await;
        // A registered sum_count view over the MV is a changelog consumer.
        runtime
            .metadata()
            .upsert_view(
                &mv.table_id,
                &serde_json::json!({
                    "kind": "sum_count",
                    "source_table_id": mv.table_id,
                }),
            )
            .await
            .unwrap();

        let context = refresh_session();
        let frame = delta_frame(&context).await;
        let collapsed = collapse_update_delta(runtime.metadata(), &context, &mv, frame)
            .await
            .unwrap();
        assert_eq!(
            rows_in_order(collapsed).await,
            vec![
                ("b".to_string(), 5, "delete".to_string(), EPOCH),
                ("b".to_string(), 20, "insert".to_string(), EPOCH),
            ]
        );
    }

    #[tokio::test]
    async fn without_a_consumer_the_delete_is_collapsed() {
        let runtime = IvmRuntime::from_env().await.unwrap();
        runtime.init_schema().await.unwrap();
        let dir = tempdir().unwrap();
        let mv = create_mv(&runtime, &dir).await;

        let context = refresh_session();
        let frame = delta_frame(&context).await;
        let collapsed = collapse_update_delta(runtime.metadata(), &context, &mv, frame)
            .await
            .unwrap();
        assert_eq!(
            rows_in_order(collapsed).await,
            vec![("b".to_string(), 20, "insert".to_string(), EPOCH)]
        );
    }
}
