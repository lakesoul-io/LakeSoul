// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

pub mod aggregate_selection;
pub mod join_selection;
pub mod lakesoul_scan;
pub mod merge;
pub mod repartition;
pub mod self_incremental_index_column;

mod spill;

mod datasource {
    // todo!("Implement the datasource module")
    // mod parquet;
}

#[allow(dead_code)]
pub(crate) mod empty_schema;

mod api {
    pub use super::aggregate_selection::LakeSoulAggregateStageRule;
    pub use super::join_selection::{DEFAULT_HASH_BUILD_BUDGET_BYTES, LakeSoulJoinRule};
    pub use super::lakesoul_scan::{
        LakeSoulScanConfig, LakeSoulScanExec, MIN_PARQUET_RANGE_BYTES,
        PARQUET_READ_OPTION_PREFIX, ScanFile, ScanWorkUnit, capture_read_options,
        restore_read_options,
    };
    pub use super::merge::{
        DedupPolicy, MergeInput, MergeParquetExec, MergeScanInput, MergeSource,
    };
    pub use super::repartition::RepartitionByRangeAndHashExec;
    pub use super::self_incremental_index_column::SelfIncrementalIndexColumnExec;
}

pub use api::*;
