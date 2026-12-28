// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

#[path = "catalog_contract/common.rs"]
mod common;
#[path = "catalog_contract/isolation.rs"]
mod isolation;
#[path = "catalog_contract/mapping.rs"]
mod mapping;
use crate::support;

use anyhow::{Result, ensure};
use tokio_postgres::types::Type;

/// ADBC PostgreSQL 1.13 GetObjects uses both expression and FROM-clause
/// UNNEST. The metadata hook must handle the whole query, including its binds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adbc_get_objects_constraints() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute("CREATE TABLE adbc_keys (id BIGINT NOT NULL PRIMARY KEY)")
                .await?;
            let rows = h
                .lake
                .query_typed(
                    "WITH fk_unnest AS (
                         SELECT con.conname, 'FOREIGN KEY' AS contype, conrelid,
                                UNNEST(con.conkey) AS conkey, confrelid,
                                UNNEST(con.confkey) AS confkey
                         FROM pg_catalog.pg_constraint AS con
                         JOIN pg_catalog.pg_class AS cls ON cls.oid = conrelid
                         JOIN pg_catalog.pg_namespace AS nsp ON nsp.oid = cls.relnamespace
                         WHERE con.contype = 'f' AND nsp.nspname = $1 AND cls.relname = $2
                     ), fk_names AS (
                         SELECT fk_unnest.conname, fk_unnest.contype, fk_unnest.conkey,
                                fk_unnest.confkey, attr.attname, fnsp.nspname AS fschema,
                                fcls.relname AS ftable, fattr.attname AS fattname
                         FROM fk_unnest
                         JOIN pg_catalog.pg_class AS cls ON cls.oid = fk_unnest.conrelid
                         JOIN pg_catalog.pg_class AS fcls ON fcls.oid = fk_unnest.confrelid
                         JOIN pg_catalog.pg_namespace AS fnsp ON fnsp.oid = fcls.relnamespace
                         JOIN pg_catalog.pg_attribute AS attr
                           ON attr.attnum = fk_unnest.conkey AND attr.attrelid = fk_unnest.conrelid
                         LEFT JOIN pg_catalog.pg_attribute AS fattr
                           ON fattr.attnum = fk_unnest.confkey AND fattr.attrelid = fk_unnest.confrelid
                     ), fkeys AS (
                         SELECT conname, contype, ARRAY_AGG(attname ORDER BY conkey) AS colnames,
                                fschema, ftable, ARRAY_AGG(fattname ORDER BY confkey) AS fcolnames
                         FROM fk_names GROUP BY conname, contype, fschema, ftable
                     ), other_constraints AS (
                         SELECT con.conname, CASE con.contype WHEN 'c' THEN 'CHECK'
                                WHEN 'u' THEN 'UNIQUE' WHEN 'p' THEN 'PRIMARY KEY' END AS contype,
                                ARRAY_AGG(attr.attname) AS colnames
                         FROM pg_catalog.pg_constraint AS con
                         CROSS JOIN UNNEST(conkey) AS conkeys
                         JOIN pg_catalog.pg_class AS cls ON cls.oid = con.conrelid
                         JOIN pg_catalog.pg_namespace AS nsp ON nsp.oid = cls.relnamespace
                         JOIN pg_catalog.pg_attribute AS attr
                           ON attr.attnum = conkeys AND cls.oid = attr.attrelid
                         WHERE con.contype IN ('c', 'u', 'p')
                           AND nsp.nspname = $1 AND cls.relname = $2
                         GROUP BY conname, contype
                     ) SELECT conname, contype, colnames, fschema, ftable, fcolnames FROM fkeys
                     UNION ALL
                     SELECT conname, contype, colnames, NULL, NULL, NULL FROM other_constraints",
                    &[(&"public", Type::TEXT), (&"adbc_keys", Type::TEXT)],
                )
                .await?;
            ensure!(rows.len() == 1, "expected one primary key: {rows:?}");
            ensure!(rows[0].get::<_, String>("conname") == "adbc_keys_pkey");
            ensure!(rows[0].get::<_, String>("contype") == "PRIMARY KEY");
            ensure!(rows[0].get::<_, String>("colnames") == "{id}");
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_contract_phase_three_two() -> Result<()> {
    support::run_catalog_suite(|h| {
        Box::pin(async move {
            if std::env::var("LAKESOUL_SQL_COMPAT_FAULT").as_deref() == Ok("expectation")
            {
                // Controlled negative acceptance: the live primary connection must
                // never claim the peer database identity. Keep this strictly wrong.
                common::assert_query(
                    &h.lake,
                    "catalog-injected-wrong-database",
                    "intentional wrong expected database identity",
                    "SELECT current_database()::text AS database_name",
                    &[("database_name", Type::TEXT)],
                    &common::rows(&[&[Some(h.catalog_peer_namespace()?)]]),
                    true,
                )
                .await?;
            }
            mapping::run(h).await?;
            isolation::run(h).await
        })
    })
    .await
}
