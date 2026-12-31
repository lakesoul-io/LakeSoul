// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Phase-two connection/session contracts against the real server.
//!
//! The shared harness starts a fresh `postgres-lakesoul` child and a matching
//! PostgreSQL reference schema. Cases are ordered deliberately:
//!
//! 1. session state (failed transactions, isolation),
//! 2. read-only refusals and parameter-error boundaries,
//! 3. `visibility::run` last, because it mutates the `pk_items` fixture
//!    through the management session to measure commit publication.
//!
//! `time_zone_changes_query_and_is_connection_local` is a separate normal gate:
//! it exercises `SET TIME ZONE`, its spellings, `ParameterStatus`, explicit
//! `LOCAL`/`GLOBAL` scopes and `RESET`/`DISCARD ALL` on its own harness.
//! `time_zone_follows_transaction_blocks` compares how the time zone follows
//! `COMMIT`, `ROLLBACK`, savepoints and `SET LOCAL` with PostgreSQL.
//!
//! Every case leaves both clients idle, out of any transaction, and restored to
//! the harness's UTC session settings.

#[path = "session_contract/common.rs"]
pub(crate) mod common;
#[path = "session_contract/lifecycle.rs"]
mod lifecycle;
#[path = "session_contract/readonly.rs"]
mod readonly;
#[path = "session_contract/state.rs"]
mod state;
#[path = "session_contract/transaction_settings.rs"]
mod transaction_settings;
use crate::support;
#[path = "session_contract/visibility.rs"]
mod visibility;

use anyhow::Result;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_contract_phase_two() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            state::run(h).await?;
            readonly::run(h).await?;
            // Mutates pk_items through the management session; must run last.
            visibility::run(h).await?;
            Ok(())
        })
    })
    .await
}

/// Normal gate: `SET TIME ZONE`, its spellings, `SET LOCAL` outside a block
/// and the `GLOBAL` refusal, `ParameterStatus`, and `RESET`/`DISCARD ALL` restoring this
/// connection's startup defaults without leaking to peers or new connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_zone_changes_query_and_is_connection_local() -> Result<()> {
    support::run_suite(|h| Box::pin(state::time_zone_is_connection_local(h))).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extended_parse_rejects_multiple_statements() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let before = common::snapshot(h, "before rejected Parse").await?;
            for sql in ["DELETE FROM pk_items; SELECT 1", "SELECT 1; SELECT 2"] {
                for client in [&h.lake, &h.reference] {
                    let error = client.prepare(sql).await.expect_err(
                        "Parse must reject a batch, not keep its first statement",
                    );
                    common::ensure_sqlstate(&error, "42601", sql)?;
                }
            }
            for client in [&h.lake, &h.reference] {
                let stmt = client.prepare("SELECT CAST($$a;b$$ AS TEXT); -- ;").await?;
                let value: String = client.query_one(&stmt, &[]).await?.get(0);
                assert_eq!(value, "a;b");
            }
            let after = common::snapshot(h, "after rejected Parse").await?;
            common::ensure_snapshot_unchanged(&before, &after, "rejected Parse")
        })
    })
    .await
}

/// Normal gate: `TimeZone` is transactional. `ROLLBACK`, a failed block's
/// `COMMIT` and `ROLLBACK TO SAVEPOINT` restore it, `SET LOCAL` expires with
/// the block, and `SHOW`, query results, prepared statements and
/// `ParameterStatus` all match PostgreSQL over both protocols.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_zone_follows_transaction_blocks() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(transaction_settings::time_zone_follows_transaction_blocks(
            h,
        ))
    })
    .await
}

/// Normal gate: every non-time-zone setting follows transaction blocks like
/// PostgreSQL (`SET`/`SET LOCAL`/`RESET`/`RESET ALL`/savepoints/failure).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_follow_transaction_blocks() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(transaction_settings::settings_follow_transaction_blocks(h))
    })
    .await
}

/// Normal gate: LakeSoul-only settings (`datafusion.*`, `ivfflat.probes`,
/// `lakesoul.*`, `statement_timeout`, `row_security`, `set_config`) follow
/// transaction blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lakesoul_settings_follow_transaction_blocks() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(transaction_settings::lakesoul_settings_follow_transaction_blocks(h))
    })
    .await
}
