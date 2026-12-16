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

async fn fixture_discard_paths(client: &MetaDataClientRef) -> TestResult<Vec<String>> {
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
        insert_cleanup_fixture(&client, &table_id, &table_path, &old, &pending).await?;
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
            config: CleanConfig {
                period: Duration::from_secs(60),
                // Zero keeps the two-tick test fast.
                discard_retention: Duration::from_secs(0),
                discard_page_size: NonZeroUsize::new(100).unwrap(),
                partitions_per_tick: NonZeroUsize::new(100).unwrap(),
                stale_stage_retention: Duration::from_secs(86_400),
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
            discovery: None,
            cursor: Mutex::default(),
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
    let shutdown = CancellationToken::new();
    runner
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
        .await?;

    // Tick 1 drains the due discard row, then retires partition version 1
    // and queues its file for physical deletion.
    assert!(!std::path::Path::new(&fixture.pending).exists());
    assert!(!std::path::Path::new(&fixture.pending_sidecar).exists());
    assert_eq!(
        fixture.discard_paths().await?,
        std::slice::from_ref(&fixture.old)
    );
    assert_eq!(fixture.partition_versions().await?, [2]);
    assert_eq!(fixture.commit_count().await?, 1);
    assert!(std::path::Path::new(&fixture.old).exists());

    // Tick 2 sees the freshly queued file as due because retention is zero.
    tokio::time::sleep(Duration::from_millis(20)).await;
    runner
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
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
    let shutdown = CancellationToken::new();
    runner
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
        .await?;

    assert!(std::path::Path::new(&fixture.old).exists());
    assert!(std::path::Path::new(&fixture.old_sidecar).exists());
    assert!(std::path::Path::new(&fixture.pending).exists());
    assert!(std::path::Path::new(&fixture.pending_sidecar).exists());
    assert_eq!(
        fixture.discard_paths().await?,
        std::slice::from_ref(&fixture.pending)
    );
    assert_eq!(fixture.partition_versions().await?, [1, 2]);
    assert_eq!(fixture.commit_count().await?, 2);
    fixture.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn runner_sweeps_stale_staged_commits_and_shadow_previews_them() -> TestResult {
    let fixture = Fixture::new().await?;
    let stale_file = fixture._dir.path().join("stale.parquet");
    std::fs::write(&stale_file, b"data")?;
    let stale_path = stale_file.to_string_lossy().into_owned();
    let pool = fixture.pool().await;
    let conn = pool.get(QueryType::RW).await?;
    let now_ms: i64 = conn
        .query_one(
            "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
            &[],
        )
        .await?
        .get(0);
    let table_id: String = conn
        .query_one("select table_id from table_info limit 1", &[])
        .await?
        .get(0);
    conn.execute(
        "insert into data_commit_info
             (table_id, partition_desc, commit_id, file_ops, commit_op, committed, timestamp, domain)
         values ($1, 'p', '00000000-0000-0000-0000-000000000007',
                 array[row($2, 'add', 10, '')::public.data_file_op],
                 'AppendCommit', false, $3, 'public')",
        &[&table_id, &stale_path, &(now_ms - 3 * 86_400_000)],
    )
    .await?;

    let shutdown = CancellationToken::new();
    let shadow = fixture.runner(true);
    shadow
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
        .await?;
    let staged: i64 = conn
        .query_one(
            "select count(*) from data_commit_info where committed is not true",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(staged, 1, "shadow tick must leave stale staged rows intact");
    assert!(
        !fixture.discard_paths().await?.contains(&stale_path),
        "shadow tick must not enqueue stale files"
    );

    let live = fixture.runner(false);
    live.tick(Instant::now() + Duration::from_secs(30), &shutdown)
        .await?;
    let staged: i64 = conn
        .query_one(
            "select count(*) from data_commit_info where committed is not true",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(staged, 0, "live tick must remove stale staged rows");
    assert!(
        fixture.discard_paths().await?.contains(&stale_path),
        "live tick must queue the stale file for discard"
    );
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
async fn s3_runner_deletes_warehouse_objects_and_keeps_foreign_bucket_paths() -> TestResult
{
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
        config: CleanConfig {
            period: Duration::from_secs(60),
            discard_retention: Duration::from_secs(0),
            discard_page_size: NonZeroUsize::new(100).unwrap(),
            partitions_per_tick: NonZeroUsize::new(100).unwrap(),
            stale_stage_retention: Duration::from_secs(86_400),
            shadow: false,
        },
        source: client.clone(),
        partitions: PartitionCleaner::new(client.clone(), Duration::from_secs(86_400))
            .expect("one day fits in i64 milliseconds"),
        discard: DiscardCleaner::new(client.clone(), session.runtime_env()),
        discovery: None,
        cursor: Mutex::default(),
    };
    let shutdown = CancellationToken::new();

    let old_key = old
        .strip_prefix(bucket_prefix.as_str())
        .expect("warehouse bucket prefix");
    let pending_key = pending
        .strip_prefix(bucket_prefix.as_str())
        .expect("warehouse bucket prefix");

    runner
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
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
        .tick(Instant::now() + Duration::from_secs(30), &shutdown)
        .await?;

    // Tick 2 deletes the queued history file; only the foreign-bucket row
    // remains.
    assert!(!s3_object_exists(&store, old_key).await);
    assert!(!s3_object_exists(&store, &format!("{old_key}.blobref")).await);
    assert_eq!(
        fixture_discard_paths(&client).await?,
        std::slice::from_ref(&foreign)
    );

    let conn = setup.get(QueryType::RW).await?;
    conn.batch_execute(&format!("drop schema if exists {schema} cascade"))
        .await?;
    Ok(())
}
