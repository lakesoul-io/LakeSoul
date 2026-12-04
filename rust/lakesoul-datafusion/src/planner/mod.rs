// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The [`datafusion::physical_plan`] and [`datafusion::logical_expr`] implementation for LakeSoul table.

pub mod checked_arithmetic;
pub mod delete;
pub mod fold_vector_literals;
mod physical_planner;
pub mod query_planner;
mod schema;
pub mod text_score_rule;
pub mod text_search_rule;
pub mod update;
pub mod upsert;
pub mod vector_search_rule;

pub use query_planner::LakeSoulQueryPlanner;
