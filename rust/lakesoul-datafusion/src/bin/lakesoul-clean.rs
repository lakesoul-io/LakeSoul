// SPDX-License-Identifier: Apache-2.0

use std::{net::SocketAddr, num::NonZeroUsize, sync::Arc, time::Duration};

use clap::Parser;
use datafusion::common::{DataFusionError, Result};
use lakesoul_datafusion::{
    MetaDataClient,
    cli::CoreArgs,
    discard::DiscardCleaner,
    partition_cleanup::{
        ApplyResult, CleanupCandidate, CleanupKind, PartitionCleaner, PlanResult,
    },
    session::LakeSoulSessionFactory,
};
use lakesoul_metadata::{
    MetaDataClientRef, QueryType,
    discard::{DiscardCursor, PathDecision},
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    core: CoreArgs,
    #[arg(long)]
    metrics_addr: Option<SocketAddr>,
    #[arg(long,default_value_t=60,value_parser=clap::value_parser!(u64).range(1..))]
    period_seconds: u64,
    /// Retention windows in seconds, measured against the source database clock.
    #[arg(long,value_parser=clap::value_parser!(u64).range(1..))]
    history_retention_seconds: u64,
    #[arg(long,value_parser=clap::value_parser!(u64).range(1..=9_223_372_036_854_775))]
    discard_retention_seconds: u64,
    #[arg(long, default_value = "100")]
    discard_page_size: NonZeroUsize,
    #[arg(long, default_value = "100")]
    partitions_per_tick: NonZeroUsize,
    #[arg(long)]
    partition_ttl: bool,
    /// Preview plans and discard decisions without applying them.
    #[arg(long)]
    shadow: bool,
}

#[derive(Default)]
struct Cursor {
    discard: Option<DiscardCursor>,
    partition: Option<(String, String)>,
    partitions_first: bool,
}

struct CleanRunner {
    args: Args,
    source: MetaDataClientRef,
    partitions: PartitionCleaner,
    discard: DiscardCleaner,
    cursor: Mutex<Cursor>,
    stop: CancellationToken,
}

impl CleanRunner {
    async fn run(&self, shutdown: CancellationToken) -> Result<()> {
        let period = Duration::from_secs(self.args.period_seconds);
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let deadline = Instant::now()
                .checked_add(period)
                .ok_or_else(|| DataFusionError::Plan("invalid clean period".into()))?;
            let tick = self.tick(deadline);
            tokio::pin!(tick);
            let result = tokio::select! {
                biased;
                _=shutdown.cancelled()=>{self.stop.cancel();tick.await}
                result=&mut tick=>result
            };
            match result {
                Ok(()) => info!(shadow = self.args.shadow, "cleanup tick finished"),
                Err(e) => {
                    metrics::counter!("lakesoul_clean_tick_errors_total").increment(1);
                    error!(%e, "cleanup tick failed");
                }
            }
            tokio::select! {_=shutdown.cancelled()=>return Ok(()),_=tokio::time::sleep_until(deadline)=>{}}
        }
    }

    async fn tick(&self, deadline: Instant) -> Result<()> {
        let mut cursor = self.cursor.lock().await;
        let ready = || !self.stop.is_cancelled() && Instant::now() < deadline;
        if !ready() {
            return Ok(());
        }
        let pool = self.source.pooled_client().lock().await.clone();
        let now_ms: i64 = {
            let db = pool
                .get(QueryType::RW)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            db.query_one(
                "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
                &[],
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .get(0)
        };
        let cutoff =
            now_ms.saturating_sub(self.args.discard_retention_seconds as i64 * 1000);
        // If one phase consumes the whole tick, give the other phase first turn next time.
        let first = cursor.partitions_first;
        cursor.partitions_first = !first;
        for partition_phase in [first, !first] {
            if !ready() {
                break;
            }
            if !partition_phase {
                loop {
                    if !ready() {
                        break;
                    }
                    let page = if self.args.shadow {
                        self.discard
                            .preview_discard_batch(
                                cutoff,
                                cursor.discard.as_ref(),
                                self.args.discard_page_size.get(),
                            )
                            .await
                    } else {
                        self.discard
                            .clean_discard_batch(
                                cutoff,
                                cursor.discard.as_ref(),
                                self.args.discard_page_size.get(),
                            )
                            .await
                    };
                    let page = match page {
                        Ok(p) => p,
                        Err(e) => {
                            error!(%e, "discard page failed");
                            break;
                        }
                    };
                    for (path, decision) in page.results {
                        if self.args.shadow {
                            info!(%path, ?decision, "discard preview");
                        } else if let PathDecision::Failed(reason) = decision {
                            error!(%path, %reason, "discard delete failed");
                        }
                    }
                    cursor.discard = page.next;
                    if cursor.discard.is_none() {
                        break;
                    }
                }
                continue;
            }
            let candidates = match self.partitions.scan_cleanup_candidates(now_ms).await {
                Ok(c) => c,
                Err(e) => {
                    error!(%e, "partition scan failed");
                    continue;
                }
            };
            let groups = ordered_partitions(candidates, cursor.partition.as_ref());
            for (key, candidates) in
                groups.into_iter().take(self.args.partitions_per_tick.get())
            {
                if !ready() {
                    break;
                }
                // The entire partition is one batch. Finish its TTL/history decision before advancing.
                'partition_kinds: for candidate in candidates {
                    let mut replans = 0;
                    loop {
                        let plan = match candidate.kind {
                            CleanupKind::History => {
                                self.partitions.plan_history(&candidate, now_ms).await
                            }
                            CleanupKind::PartitionTtl => {
                                self.partitions
                                    .plan_partition_ttl(&candidate, now_ms)
                                    .await
                            }
                        };
                        let plan = match plan {
                            Ok(PlanResult::Ready(plan)) => plan,
                            Ok(PlanResult::Skip) => {
                                if self.args.shadow {
                                    info!(?candidate, "skip");
                                }
                                break;
                            }
                            Ok(PlanResult::Deferred(reason)) => {
                                info!(?candidate, reason, "partition deferred");
                                break;
                            }
                            Err(e) => {
                                error!(?candidate, %e, "partition plan failed");
                                break;
                            }
                        };
                        if self.args.shadow {
                            info!(?candidate,versions=?plan.versions(),commits=?plan.commits(),paths=?plan.paths(),"partition cleanup preview");
                            if candidate.kind == CleanupKind::PartitionTtl {
                                break 'partition_kinds;
                            }
                            break;
                        }
                        match self.partitions.apply_partition_plan(&plan).await {
                            Ok(ApplyResult::Applied) => {
                                if candidate.kind == CleanupKind::PartitionTtl {
                                    break 'partition_kinds;
                                }
                                break;
                            }
                            Ok(ApplyResult::Replan) if replans == 0 && ready() => {
                                replans += 1;
                                continue;
                            }
                            Ok(ApplyResult::Replan) => break,
                            Ok(ApplyResult::Deferred(reason)) => {
                                info!(?candidate, reason, "apply deferred");
                                break;
                            }
                            Err(e) => {
                                error!(?candidate, %e, "partition cleanup failed");
                                break;
                            }
                        }
                    }
                }
                cursor.partition = Some(key);
            }
        }
        Ok(())
    }
}

type PartitionKey = (String, String);
fn ordered_partitions(
    candidates: Vec<CleanupCandidate>,
    after: Option<&PartitionKey>,
) -> Vec<(PartitionKey, Vec<CleanupCandidate>)> {
    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
    for candidate in candidates {
        groups
            .entry((candidate.table_id.clone(), candidate.partition_desc.clone()))
            .or_default()
            .push(candidate);
    }
    let mut groups: Vec<_> = groups.into_iter().collect();
    for (_, kinds) in &mut groups {
        kinds.sort_by_key(|c| c.kind == CleanupKind::History);
    }
    if let Some(after) = after {
        let start = groups.partition_point(|(key, _)| key <= after);
        groups.rotate_left(start);
    }
    groups
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();
    if let Some(addr) = args.metrics_addr {
        lakesoul_observability::install_prometheus_metrics(
            lakesoul_observability::PrometheusMetricsConfig::new("lakesoul-clean", addr),
        )?;
    }
    let source = Arc::new(MetaDataClient::from_env().await?);
    let session = LakeSoulSessionFactory::new(source.clone(), &args.core)
        .map_err(|e| e.to_string())?
        .create_local_session()
        .map_err(|e| e.to_string())?;
    let mut partitions = PartitionCleaner::new(
        source.clone(),
        Duration::from_secs(args.history_retention_seconds),
    )?;
    if args.partition_ttl {
        partitions = partitions.with_partition_ttl()?;
    }
    let discard = DiscardCleaner::new(source.clone(), session.runtime_env());
    let runner = CleanRunner {
        source,
        args,
        partitions,
        discard,
        cursor: Mutex::default(),
        stop: CancellationToken::new(),
    };
    let shutdown = CancellationToken::new();
    let signal = shutdown.clone();
    #[cfg(unix)]
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    });
    runner.run(shutdown).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use lakesoul_metadata::{
        PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, PooledClient, pg_config_from_env,
    };
    use object_store::{ObjectStoreExt, path::Path as ObjectPath};
    use tempfile::TempDir;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    /// One isolated metadata schema plus real local object files.
    ///
    /// The runner scans every row in the metadata tables it can see, so the
    /// test points its own `MetaDataClient` at a shadow schema through
    /// `search_path`. The public tables stay untouched even when another test
    /// binary has already populated them.
    struct Fixture {
        _dir: TempDir,
        schema: String,
        old: String,
        old_sidecar: String,
        pending: String,
        pending_sidecar: String,
        setup: PooledClient,
        client: MetaDataClientRef,
    }

    fn sql_string(value: &str) -> String {
        value.replace('\'', "''")
    }

    async fn create_cleanup_schema(pool: &PooledClient, schema: &str) -> TestResult {
        let conn = pool.get(QueryType::RW).await?;
        conn.batch_execute(&format!(
            "create schema {schema};
             create table {schema}.table_info (like public.table_info including all);
             create table {schema}.partition_info (like public.partition_info including all);
             create table {schema}.data_commit_info
                 (like public.data_commit_info including all);
             create table {schema}.discard_compressed_file_info
                 (like public.discard_compressed_file_info including all);"
        ))
        .await?;
        Ok(())
    }

    async fn insert_cleanup_fixture(
        client: &MetaDataClientRef,
        table_id: &str,
        table_path: &str,
        old: &str,
        pending: &str,
    ) -> TestResult {
        let pool = client.pooled_client().lock().await.clone();
        let conn = pool.get(QueryType::RW).await?;
        let now_ms: i64 = conn
            .query_one(
                "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
                &[],
            )
            .await?
            .get(0);
        let older_ms = now_ms - 3 * 86_400_000;
        let newer_ms = now_ms - 2 * 86_400_000;
        let table_id = sql_string(table_id);
        let table_path = sql_string(table_path);
        let old_sql = sql_string(old);
        let pending_sql = sql_string(pending);
        conn.batch_execute(&format!(
            "insert into table_info(table_id,table_namespace,table_name,table_path,properties)
             values ('{table_id}','default','{table_id}','{table_path}','{{}}'::json);
             insert into data_commit_info(table_id,partition_desc,commit_id,file_ops,commit_op,committed,timestamp) values
               ('{table_id}','p','00000000-0000-0000-0000-000000000001',
                array[row('{old_sql}','add',10,'')::public.data_file_op,
                      row('shared.parquet','add',10,'')::public.data_file_op],
                'AppendCommit',true,{older_ms}),
               ('{table_id}','p','00000000-0000-0000-0000-000000000002',
                array[row('shared.parquet','add',10,'')::public.data_file_op,
                      row('new.parquet','add',10,'')::public.data_file_op],
                'UpdateCommit',true,{newer_ms});
             insert into partition_info(table_id,partition_desc,version,commit_op,timestamp,snapshot) values
               ('{table_id}','p',1,'AppendCommit',{older_ms},array['00000000-0000-0000-0000-000000000001'::uuid]),
               ('{table_id}','p',2,'UpdateCommit',{newer_ms},array['00000000-0000-0000-0000-000000000002'::uuid]);
             insert into discard_compressed_file_info(file_path,table_path,partition_desc,timestamp,t_date)
             values ('{pending_sql}','{table_path}','p',{older_ms},current_date);"
        ))
        .await?;
        Ok(())
    }

    async fn fixture_discard_paths(
        client: &MetaDataClientRef,
    ) -> TestResult<Vec<String>> {
        let pool = client.pooled_client().lock().await.clone();
        let conn = pool.get(QueryType::RW).await?;
        Ok(conn
            .query(
                "select file_path from discard_compressed_file_info order by file_path",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    async fn s3_object_exists(store: &impl object_store::ObjectStore, key: &str) -> bool {
        store.head(&ObjectPath::from(key)).await.is_ok()
    }

    impl Fixture {
        async fn new() -> TestResult<Self> {
            let config = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
            let setup = MetaDataClient::from_config(config.clone(), None)
                .await?
                .pooled_client()
                .lock()
                .await
                .clone();
            let suffix = uuid::Uuid::new_v4().simple();
            let schema = format!("clean_e2e_{suffix}");
            let table_id = format!("clean-e2e-{suffix}");
            let dir = tempfile::tempdir()?;
            let table_path = dir.path().join("warehouse").to_string_lossy().into_owned();
            let old_path = dir.path().join("old.parquet");
            let pending_path = dir.path().join("pending.parquet");
            std::fs::write(&old_path, b"data")?;
            std::fs::write(format!("{}.blobref", old_path.display()), b"refs")?;
            std::fs::write(&pending_path, b"data")?;
            std::fs::write(format!("{}.blobref", pending_path.display()), b"refs")?;
            let old = old_path.to_string_lossy().into_owned();
            let pending = pending_path.to_string_lossy().into_owned();

            create_cleanup_schema(&setup, &schema).await?;

            // The fixture inserts below are unqualified, so they must run
            // through the schema-scoped client rather than the setup pool.
            let scoped = format!("{config} options='-c search_path={schema},public'");
            let client = Arc::new(MetaDataClient::from_config(scoped, None).await?);
            insert_cleanup_fixture(&client, &table_id, &table_path, &old, &pending)
                .await?;
            let old_sidecar = format!("{old}.blobref");
            let pending_sidecar = format!("{pending}.blobref");
            Ok(Self {
                _dir: dir,
                schema,
                old,
                old_sidecar,
                pending,
                pending_sidecar,
                setup,
                client,
            })
        }

        fn runner(&self, shadow: bool) -> CleanRunner {
            CleanRunner {
                args: Args {
                    core: CoreArgs::default(),
                    metrics_addr: None,
                    period_seconds: 60,
                    history_retention_seconds: 86_400,
                    // The CLI floor is 1s; zero keeps the two-tick test fast.
                    discard_retention_seconds: 0,
                    discard_page_size: NonZeroUsize::new(100).unwrap(),
                    partitions_per_tick: NonZeroUsize::new(100).unwrap(),
                    partition_ttl: false,
                    shadow,
                },
                source: self.client.clone(),
                partitions: PartitionCleaner::new(
                    self.client.clone(),
                    Duration::from_secs(86_400),
                )
                .expect("one day fits in i64 milliseconds"),
                discard: DiscardCleaner::new(
                    self.client.clone(),
                    Arc::new(RuntimeEnv::default()),
                ),
                cursor: Mutex::default(),
                stop: CancellationToken::new(),
            }
        }

        async fn pool(&self) -> PooledClient {
            self.client.pooled_client().lock().await.clone()
        }

        async fn discard_paths(&self) -> TestResult<Vec<String>> {
            let pool = self.pool().await;
            let conn = pool.get(QueryType::RW).await?;
            Ok(conn
                .query(
                    "select file_path from discard_compressed_file_info order by file_path",
                    &[],
                )
                .await?
                .into_iter()
                .map(|row| row.get(0))
                .collect())
        }

        async fn partition_versions(&self) -> TestResult<Vec<i32>> {
            let pool = self.pool().await;
            let conn = pool.get(QueryType::RW).await?;
            Ok(conn
                .query("select version from partition_info order by version", &[])
                .await?
                .into_iter()
                .map(|row| row.get(0))
                .collect())
        }

        async fn commit_count(&self) -> TestResult<i64> {
            let pool = self.pool().await;
            let conn = pool.get(QueryType::RW).await?;
            Ok(conn
                .query_one("select count(*) from data_commit_info", &[])
                .await?
                .get(0))
        }

        async fn teardown(&self) -> TestResult {
            let conn = self.setup.get(QueryType::RW).await?;
            conn.batch_execute(&format!("drop schema if exists {} cascade", self.schema))
                .await?;
            Ok(())
        }
    }

    #[test]
    fn rotates_by_partition_and_processes_ttl_first() {
        let candidate = |part: &str, kind| CleanupCandidate {
            table_id: "t".into(),
            partition_desc: part.into(),
            kind,
        };
        let a = ("t".to_owned(), "a".to_owned());
        let b = ("t".to_owned(), "b".to_owned());
        let groups = ordered_partitions(
            vec![
                candidate("a", CleanupKind::History),
                candidate("b", CleanupKind::History),
                candidate("b", CleanupKind::PartitionTtl),
            ],
            Some(&a),
        );
        assert_eq!(
            groups[0],
            (
                b,
                vec![
                    candidate("b", CleanupKind::PartitionTtl),
                    candidate("b", CleanupKind::History)
                ]
            )
        );
        assert_eq!(groups[1].0, a);
    }

    #[tokio::test]
    async fn runner_retires_history_then_deletes_the_queued_file() -> TestResult {
        let fixture = Fixture::new().await?;
        let runner = fixture.runner(false);
        runner
            .tick(Instant::now() + Duration::from_secs(30))
            .await?;

        // Tick 1 drains the due discard row, then retires partition version 1
        // and queues its file for physical deletion.
        assert!(!std::path::Path::new(&fixture.pending).exists());
        assert!(!std::path::Path::new(&fixture.pending_sidecar).exists());
        assert_eq!(fixture.discard_paths().await?, [fixture.old.clone()]);
        assert_eq!(fixture.partition_versions().await?, [2]);
        assert_eq!(fixture.commit_count().await?, 1);
        assert!(std::path::Path::new(&fixture.old).exists());

        // Tick 2 sees the freshly queued file as due because retention is zero.
        tokio::time::sleep(Duration::from_millis(20)).await;
        runner
            .tick(Instant::now() + Duration::from_secs(30))
            .await?;

        assert!(!std::path::Path::new(&fixture.old).exists());
        assert!(!std::path::Path::new(&fixture.old_sidecar).exists());
        assert!(fixture.discard_paths().await?.is_empty());
        assert_eq!(fixture.partition_versions().await?, [2]);
        fixture.teardown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn shadow_runner_leaves_files_metadata_and_queue_unchanged() -> TestResult {
        let fixture = Fixture::new().await?;
        let runner = fixture.runner(true);
        runner
            .tick(Instant::now() + Duration::from_secs(30))
            .await?;

        assert!(std::path::Path::new(&fixture.old).exists());
        assert!(std::path::Path::new(&fixture.old_sidecar).exists());
        assert!(std::path::Path::new(&fixture.pending).exists());
        assert!(std::path::Path::new(&fixture.pending_sidecar).exists());
        assert_eq!(fixture.discard_paths().await?, [fixture.pending.clone()]);
        assert_eq!(fixture.partition_versions().await?, [1, 2]);
        assert_eq!(fixture.commit_count().await?, 2);
        fixture.teardown().await?;
        Ok(())
    }

    /// End-to-end deletion through the same session runtime `main` builds.
    ///
    /// This needs the CI RustFS service:
    /// `LAKESOUL_TEST_S3_ENDPOINT/BUCKET/ACCESS_KEY/SECRET_KEY`. Without them
    /// the test is skipped, so the local-file E2E above remains the default.
    /// It also pins the current multi-bucket limitation: only paths under the
    /// configured warehouse bucket have a registered object store.
    #[tokio::test]
    async fn s3_runner_deletes_warehouse_objects_and_keeps_foreign_bucket_paths()
    -> TestResult {
        let (Ok(endpoint), Ok(bucket), Ok(access_key), Ok(secret_key)) = (
            std::env::var("LAKESOUL_TEST_S3_ENDPOINT"),
            std::env::var("LAKESOUL_TEST_S3_BUCKET"),
            std::env::var("LAKESOUL_TEST_S3_ACCESS_KEY"),
            std::env::var("LAKESOUL_TEST_S3_SECRET_KEY"),
        ) else {
            eprintln!("skipping S3 clean e2e: LAKESOUL_TEST_S3_* is not set");
            return Ok(());
        };

        let config = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
        let setup = MetaDataClient::from_config(config.clone(), None)
            .await?
            .pooled_client()
            .lock()
            .await
            .clone();
        let suffix = uuid::Uuid::new_v4().simple();
        let schema = format!("clean_e2e_s3_{suffix}");
        let table_id = format!("clean-e2e-s3-{suffix}");
        create_cleanup_schema(&setup, &schema).await?;

        let scoped = format!("{config} options='-c search_path={schema},public'");
        let client = Arc::new(MetaDataClient::from_config(scoped, None).await?);

        let prefix = format!("clean-e2e-{suffix}");
        let table_path = format!("s3://{bucket}/{prefix}/warehouse");
        let old = format!("s3://{bucket}/{prefix}/old.parquet");
        let pending = format!("s3://{bucket}/{prefix}/pending.parquet");
        let foreign = format!("s3://{bucket}-other/{prefix}/foreign.parquet");
        let bucket_prefix = format!("s3://{bucket}/");

        let store = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(&bucket)
            .with_endpoint(&endpoint)
            .with_region("us-east-1")
            .with_access_key_id(&access_key)
            .with_secret_access_key(&secret_key)
            .with_virtual_hosted_style_request(false)
            .with_allow_http(true)
            .build()?;
        for path in [&old, &pending] {
            let key = path
                .strip_prefix(bucket_prefix.as_str())
                .expect("warehouse bucket prefix");
            store
                .put(&ObjectPath::from(key), b"data".to_vec().into())
                .await?;
            store
                .put(
                    &ObjectPath::from(format!("{key}.blobref")),
                    b"refs".to_vec().into(),
                )
                .await?;
        }

        insert_cleanup_fixture(&client, &table_id, &table_path, &old, &pending).await?;
        {
            let pool = client.pooled_client().lock().await.clone();
            let conn = pool.get(QueryType::RW).await?;
            let now_ms: i64 = conn
                .query_one(
                    "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
                    &[],
                )
                .await?
                .get(0);
            let timestamp = now_ms - 3 * 86_400_000;
            conn.execute(
                "insert into discard_compressed_file_info
                     (file_path,table_path,partition_desc,timestamp,t_date)
                 values ($1,$2,'p',$3,current_date)",
                &[&foreign, &table_path, &timestamp],
            )
            .await?;
        }

        let core = CoreArgs {
            warehouse_prefix: Some(format!("s3://{bucket}/clean-e2e")),
            endpoint: Some(endpoint),
            s3_bucket: Some(bucket.clone()),
            s3_access_key: Some(access_key),
            s3_secret_key: Some(secret_key),
            ..Default::default()
        };
        let session = LakeSoulSessionFactory::new(client.clone(), &core)
            .map_err(|error| error.to_string())?
            .create_local_session()
            .map_err(|error| error.to_string())?;
        let runner = CleanRunner {
            args: Args {
                core: core.clone(),
                metrics_addr: None,
                period_seconds: 60,
                history_retention_seconds: 86_400,
                discard_retention_seconds: 0,
                discard_page_size: NonZeroUsize::new(100).unwrap(),
                partitions_per_tick: NonZeroUsize::new(100).unwrap(),
                partition_ttl: false,
                shadow: false,
            },
            source: client.clone(),
            partitions: PartitionCleaner::new(
                client.clone(),
                Duration::from_secs(86_400),
            )
            .expect("one day fits in i64 milliseconds"),
            discard: DiscardCleaner::new(client.clone(), session.runtime_env()),
            cursor: Mutex::default(),
            stop: CancellationToken::new(),
        };

        let old_key = old
            .strip_prefix(bucket_prefix.as_str())
            .expect("warehouse bucket prefix");
        let pending_key = pending
            .strip_prefix(bucket_prefix.as_str())
            .expect("warehouse bucket prefix");

        runner
            .tick(Instant::now() + Duration::from_secs(30))
            .await?;

        // Tick 1 drains the due warehouse-bucket row, keeps the foreign-bucket
        // row queued because no store is registered for it, and only enqueues
        // the retired history file.
        assert!(s3_object_exists(&store, old_key).await);
        assert!(s3_object_exists(&store, &format!("{old_key}.blobref")).await);
        assert!(!s3_object_exists(&store, pending_key).await);
        assert!(!s3_object_exists(&store, &format!("{pending_key}.blobref")).await);
        let mut expected = vec![foreign.clone(), old.clone()];
        expected.sort();
        let mut queued = fixture_discard_paths(&client).await?;
        queued.sort();
        assert_eq!(queued, expected);

        tokio::time::sleep(Duration::from_millis(20)).await;
        runner
            .tick(Instant::now() + Duration::from_secs(30))
            .await?;

        // Tick 2 deletes the queued history file; only the foreign-bucket row
        // remains.
        assert!(!s3_object_exists(&store, old_key).await);
        assert!(!s3_object_exists(&store, &format!("{old_key}.blobref")).await);
        assert_eq!(fixture_discard_paths(&client).await?, [foreign.clone()]);

        let conn = setup.get(QueryType::RW).await?;
        conn.batch_execute(&format!("drop schema if exists {schema} cascade"))
            .await?;
        Ok(())
    }
}
