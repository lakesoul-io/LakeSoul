// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, Result, ensure};
use lakesoul_metadata::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
use tokio_postgres::{Client, Config};

use crate::pg_commit_proxy::{CommitReplyDropper, PARTITION_INFO_FAULTS};
use crate::support::{self, Harness};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_publication_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            rollback_with_independent_peer(h).await?;
            retries_at_metadata_commit(h).await?;
            lost_successful_commit_reply(h).await
        })
    })
    .await
}

async fn create(h: &Harness, table: &str) -> Result<String> {
    h.lake.batch_execute(&format!("CREATE TABLE {table} (id INTEGER NOT NULL, part INTEGER NOT NULL) PARTITIONED BY (part) WITH (file_format = 'parquet')")).await?;
    Ok(h.reference.query_one(
        "SELECT table_id FROM public.table_info WHERE table_namespace = $1 AND table_name = $2",
        &[&h.lake_namespace, &table],
    ).await?.get(0))
}

async fn metadata(h: &Harness, id: &str) -> Result<Vec<(String, i64, i64, i64)>> {
    Ok(h.reference.query(
        "SELECT part, (SELECT count(*) FROM public.partition_info p WHERE p.table_id = $1 AND p.partition_desc = part),
            (SELECT count(*) FROM public.data_commit_info c WHERE c.table_id = $1 AND c.partition_desc = part),
            (SELECT count(*) FROM public.data_commit_info c WHERE c.table_id = $1 AND c.partition_desc = part AND c.committed)
         FROM (SELECT partition_desc AS part FROM public.partition_info WHERE table_id = $1
               UNION SELECT partition_desc AS part FROM public.data_commit_info WHERE table_id = $1) parts
         ORDER BY part",
        &[&id],
    ).await?.into_iter().map(|r| (r.get(0), r.get(1), r.get(2), r.get(3))).collect())
}

async fn rows(client: &Client, table: &str) -> Result<Vec<(i32, i32)>> {
    Ok(client
        .query(&format!("SELECT id, part FROM {table} ORDER BY id"), &[])
        .await?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

fn state(error: &tokio_postgres::Error) -> Option<&str> {
    error.code().map(tokio_postgres::error::SqlState::code)
}

async fn rollback_with_independent_peer(h: &Harness) -> Result<()> {
    let id = create(h, "append_abort").await?;
    let peer = h.connect_peer_coordinator().await?;
    h.lake
        .batch_execute("INSERT INTO append_abort VALUES (1, 1)")
        .await?;
    let initial = h.table_file_bytes("append_abort").await?;
    ensure!(initial.len() == 1, "expected one baseline file");

    let gate = h.connect_reference().await?;
    let pid: i32 = gate.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let key = i64::from(pid);
    gate.query_one("SELECT pg_advisory_lock($1)", &[&key])
        .await?;
    let fault = format!("append_abort_{pid}");
    // The writer holds its first partition insert while the gate is closed.
    let faults = PARTITION_INFO_FAULTS.lock().await;
    h.reference
        .batch_execute(&format!(
            "
        CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.table_id = '{id}' AND NEW.partition_desc = 'part=2' THEN
                PERFORM pg_advisory_xact_lock({key}::bigint);
                RAISE EXCEPTION 'injected failure on second partition';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER {fault} BEFORE INSERT ON public.partition_info
            FOR EACH ROW EXECUTE FUNCTION public.{fault}();"
        ))
        .await?;

    let write = h
        .lake
        .simple_query("INSERT INTO append_abort VALUES (10, 1), (20, 2)");
    tokio::pin!(write);
    let concurrent = async {
        // part=2 sorts after part=1: this waiter proves the writer reached the
        // second partition while its first partition is still uncommitted.
        h.wait_for_metadata_blocker(pid).await?;
        peer.execute("INSERT INTO append_abort VALUES (30, 3)", &[])
            .await?;
        ensure!(
            rows(&peer, "append_abort").await? == [(1, 1), (30, 3)],
            "failed writer became visible before COMMIT"
        );
        ensure!(
            metadata(h, &id).await?
                == [("part=1".into(), 1, 1, 1), ("part=3".into(), 1, 1, 1)],
            "writer staged durable metadata before publication"
        );
        let in_flight = h.table_file_bytes("append_abort").await?;
        ensure!(
            in_flight.len() == 4,
            "expected one file per partition from the failed writer plus both committed files"
        );
        Ok::<_, anyhow::Error>(in_flight)
    };
    let result = tokio::select! {
        observed = concurrent => observed,
        result = &mut write => Err(anyhow::anyhow!("write completed before lock barrier: {result:?}")),
    };
    gate.query_one("SELECT pg_advisory_unlock($1)", &[&key])
        .await?;
    let failed = if result.is_ok() {
        Some(write.await)
    } else {
        None
    };
    h.reference.batch_execute(&format!("DROP TRIGGER {fault} ON public.partition_info; DROP FUNCTION public.{fault}();")).await?;
    drop(faults);
    let in_flight = result?;
    let error = failed.unwrap().expect_err("injected write must fail");
    ensure!(
        error.as_db_error().is_some_and(|e| e
            .message()
            .contains("injected failure on second partition")),
        "expected injected error: {error:?}"
    );
    ensure!(
        rows(&h.lake, "append_abort").await? == [(1, 1), (30, 3)],
        "rollback changed committed rows or connection is unusable"
    );
    ensure!(
        metadata(h, &id).await?
            == [("part=1".into(), 1, 1, 1), ("part=3".into(), 1, 1, 1)],
        "failed writer left partition or commit metadata"
    );
    let remaining = h.table_file_bytes("append_abort").await?;
    ensure!(
        remaining.len() == 2
            && remaining
                .iter()
                .all(|(path, bytes)| in_flight.get(path) == Some(bytes))
            && initial
                .iter()
                .all(|(path, bytes)| remaining.get(path) == Some(bytes)),
        "cleanup removed or changed a committed file or leaked a failed file"
    );
    Ok(())
}

async fn retries_at_metadata_commit(h: &Harness) -> Result<()> {
    let id = create(h, "append_retry").await?;
    let pid: i32 = h
        .reference
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let fault = format!("append_retry_{pid}");
    let faults = PARTITION_INFO_FAULTS.lock().await;
    h.reference.batch_execute(&format!("
        CREATE SEQUENCE public.{fault};
        CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.table_id = '{id}' THEN
                IF NEW.partition_desc = 'part=1' AND nextval('public.{fault}') = 1 THEN
                    RAISE serialization_failure USING MESSAGE = 'injected at COMMIT';
                ELSIF NEW.partition_desc = 'part=2' THEN
                    PERFORM nextval('public.{fault}');
                    RAISE deadlock_detected USING MESSAGE = 'injected at COMMIT';
                END IF;
            END IF;
            RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER {fault} AFTER INSERT ON public.partition_info
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.{fault}();")).await?;
    let first = h
        .lake
        .execute("INSERT INTO append_retry VALUES (1, 1)", &[])
        .await;
    let second = h
        .lake
        .execute("INSERT INTO append_retry VALUES (2, 2)", &[])
        .await;
    let attempts: i64 = h
        .reference
        .query_one(&format!("SELECT last_value FROM public.{fault}"), &[])
        .await?
        .get(0);
    h.reference.batch_execute(&format!("DROP TRIGGER {fault} ON public.partition_info; DROP FUNCTION public.{fault}(); DROP SEQUENCE public.{fault};")).await?;
    drop(faults);
    ensure!(first.context("definite COMMIT serialization failure must be retried")? == 1);
    let error = second.expect_err("the deadlock retries must be exhausted");
    ensure!(
        state(&error) == Some("40P01"),
        "deadlock SQLSTATE lost: {error:?}"
    );
    ensure!(
        attempts == 7,
        "one serialization retry plus five deadlock attempts, got {attempts}"
    );
    ensure!(rows(&h.lake, "append_retry").await? == [(1, 1)]);
    ensure!(metadata(h, &id).await? == [("part=1".into(), 1, 1, 1)]);
    ensure!(
        h.table_file_bytes("append_retry").await?.len() == 1,
        "failed attempts left files"
    );
    Ok(())
}

async fn lost_successful_commit_reply(h: &Harness) -> Result<()> {
    let id = create(h, "append_unknown").await?;
    let config: Config =
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
    let proxy = CommitReplyDropper::start(&config).await?;
    let writer = h
        .connect_peer_with_metadata(Some((proxy.addr, &config)))
        .await?;
    proxy.arm();
    let error = writer
        .execute("INSERT INTO append_unknown VALUES (10, 1), (20, 2)", &[])
        .await
        .expect_err("lost metadata COMMIT reply must fail the PG statement");
    ensure!(
        proxy.saw_commit(),
        "proxy must observe successful metadata COMMIT before dropping its reply: {error:?}"
    );
    ensure!(
        state(&error) == Some("40003"),
        "expected unknown commit SQLSTATE, got {error:?}"
    );
    ensure!(
        metadata(h, &id).await?
            == [("part=1".into(), 1, 1, 1), ("part=2".into(), 1, 1, 1)],
        "lost COMMIT reply caused extra or missing publication"
    );
    ensure!(h.table_file_bytes("append_unknown").await?.len() == 2);
    let reader = h.connect_lake().await?;
    ensure!(
        rows(&reader, "append_unknown").await? == [(10, 1), (20, 2)],
        "reader must decode the committed Parquet files after the lost reply"
    );
    Ok(())
}
