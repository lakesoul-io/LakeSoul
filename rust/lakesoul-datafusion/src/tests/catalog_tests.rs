// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::env;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::{assert_batches_eq, assert_batches_sorted_eq};
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::session::create_session_context;
use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata_proto::entity::{Namespace, TableInfo};
use rand::Rng;
use rand::distr::Alphanumeric;

use tokio::runtime::Runtime;

use crate::catalog::{
    LakeSoulCatalog, LakeSoulNamespace, LakeSoulProviderOptions, LakeSoulTableProperty,
};
use crate::cli::CoreArgs;
use crate::create_lakesoul_session_ctx;
use crate::lakesoul_table::LakeSoulTable;
use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;

fn create_batch_i32(names: Vec<&str>, values: Vec<&[i32]>) -> RecordBatch {
    let values = values
        .into_iter()
        .map(|vec| Arc::new(Int32Array::from(Vec::from(vec))) as ArrayRef)
        .collect::<Vec<ArrayRef>>();
    let iter = names
        .into_iter()
        .zip(values)
        .map(|(name, array)| (name, array, true))
        .collect::<Vec<_>>();
    RecordBatch::try_from_iter_with_nullable(iter).unwrap()
}

fn random_namespace(prefix: &str, hash_bucket_num: usize) -> Vec<Namespace> {
    let rng = &mut rand::rng();
    (0..rng.random_range(1..10))
        .map(|_| Namespace {
            namespace: {
                let mut v = String::with_capacity(5);
                for _ in 0..10 {
                    v.push(rng.random_range('a'..='z'));
                }
                format!("{prefix}_{v}")
            },
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: Some(hash_bucket_num.to_string()),
                ..Default::default()
            })
            .unwrap(),
            comment: "this is comment".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .collect()
}

fn random_tables(
    nps: Vec<Namespace>,
    schema: SchemaRef,
) -> Vec<(Namespace, Vec<TableInfo>)> {
    let mut ret = Vec::with_capacity(nps.len());
    let rng = &mut rand::rng();
    let (schema, schema_ipc, schema_hash) = schema_to_metadata_parts(schema.as_ref());
    for np in nps {
        let n = rng.random_range(1usize..10);
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let table_name = {
                let mut v = String::with_capacity(8);
                for _ in 0..10 {
                    v.push(rng.random_range('a'..='z'));
                }
                v
            };
            let path = format!(
                "{}/test_data/{}/{}",
                env::current_dir()
                    .unwrap_or(env::temp_dir())
                    .to_str()
                    .unwrap(),
                np.namespace,
                table_name
            );
            let table_id = format!(
                "table_{}",
                rng.sample_iter(&Alphanumeric)
                    .take(22)
                    .map(char::from)
                    .collect::<String>()
            );
            v.push(TableInfo {
                table_id,
                table_namespace: np.namespace.clone(),
                table_name,
                table_path: format!("file://{}", path.clone()),
                table_schema: schema.clone(),
                table_schema_arrow_ipc: schema_ipc.clone(),
                table_schema_arrow_ipc_json_hash: schema_hash.clone(),
                properties: np.properties.clone(),
                partitions: ";range,hash".to_string(),
                domain: np.domain.clone(),
                creator: String::new(),
                pg_schema: "public".to_string(),
            })
        }
        ret.push((np, v));
    }
    ret
}

fn test_catalog_api() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        // insert data;
        let batch = create_batch_i32(
            vec!["range", "hash", "value"],
            vec![
                &[20201101, 20201101, 20201101, 20201102],
                &[1, 2, 3, 4],
                &[1, 2, 3, 4],
            ],
        );
        let pks = vec!["range".to_string(), "hash".to_string()];
        let schema = SchemaRef::new(Schema::new(
            ["range", "hash", "value"]
                .into_iter()
                .map(|name| Field::new(name, DataType::Int32, true))
                .collect::<Vec<Field>>(),
        ));

        let mut config = LakeSoulIOConfigBuilder::new()
            .with_schema(schema.clone())
            .with_primary_keys(pks)
            .build();

        let sc = Arc::new(create_session_context(&mut config).unwrap());
        let provider_options = LakeSoulProviderOptions::from_session(&sc.state());
        let data = random_tables(random_namespace("api", 4), schema.clone());

        let catalog = Arc::new(LakeSoulCatalog::new(
            client.clone(),
            provider_options.clone(),
        ));
        let dummy_schema_provider = Arc::new(LakeSoulNamespace::new(
            client.clone(),
            provider_options.clone(),
            "dummy",
        ));
        // id, path, name must be unique
        for (np, tables) in data.iter() {
            // client.create_namespace(np.clone()).await.unwrap();
            let old = catalog
                .register_schema(&np.namespace, dummy_schema_provider.clone())
                .unwrap();
            assert!(old.is_none());
            for t in tables {
                client.create_table(t.clone()).await.unwrap();
                let lakesoul_table = LakeSoulTable::for_namespace_and_name(
                    &np.namespace,
                    &t.table_name,
                    Some(client.clone()),
                )
                .await
                .unwrap();
                lakesoul_table.execute_upsert(batch.clone()).await.unwrap();
            }
        }
        assert!(
            sc.register_catalog("test_catalog_api", catalog.clone())
                .is_none()
        );
        for (np, tables) in data.iter() {
            let schema = LakeSoulNamespace::new(
                client.clone(),
                provider_options.clone(),
                &np.namespace,
            );
            // Listing methods answer from the catalog snapshot.
            schema.refresh().await.unwrap();
            let names = schema.table_names();
            debug!("{names:?}");
            assert_eq!(names.len(), tables.len());
            for name in names {
                assert!(schema.table_exist(&name));
                assert!(schema.table(&name).await.unwrap().is_some());
                assert!(schema.deregister_table(&name).unwrap().is_some());
            }
        }
    });
}

fn test_catalog_sql() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        // insert data;
        let batch = create_batch_i32(
            vec!["range", "hash", "value"],
            vec![
                &[20201101, 20201101, 20201101, 20201102],
                &[1, 2, 3, 4],
                &[1, 2, 3, 4],
            ],
        );
        let pks = vec!["range".to_string(), "hash".to_string()];
        let schema = SchemaRef::new(Schema::new(
            ["range", "hash", "value"]
                .into_iter()
                .map(|name| Field::new(name, DataType::Int32, true))
                .collect::<Vec<Field>>(),
        ));

        let mut config = LakeSoulIOConfigBuilder::new()
            .with_schema(schema.clone())
            .with_primary_keys(pks)
            .build();

        let sc = Arc::new(create_session_context(&mut config).unwrap());
        let provider_options = LakeSoulProviderOptions::from_session(&sc.state());

        let expected = &[
            "+----------+------+-------+",
            "| range    | hash | value |",
            "+----------+------+-------+",
            "| 20201101 | 1    | 1     |",
            "| 20201101 | 2    | 2     |",
            "| 20201101 | 3    | 3     |",
            "| 20201102 | 4    | 4     |",
            "+----------+------+-------+",
        ];

        let catalog = Arc::new(LakeSoulCatalog::new(
            client.clone(),
            provider_options.clone(),
        ));
        {
            let before = {
                let sql = "show tables";
                let df = sc.sql(sql).await.unwrap();
                df.collect().await.unwrap()
            };
            sc.register_catalog("test_catalog_sql", catalog.clone());
            // `show tables` reads the catalog's namespaces from its snapshot.
            catalog.snapshot().refresh().await.unwrap();
            let after = {
                let sql = "show tables";
                let df = sc.sql(sql).await.unwrap();
                df.collect().await.unwrap()
            };
            assert_ne!(after, before);
        }
        let data = random_tables(random_namespace("sql", 4), schema.clone());
        for (np, tables) in data.iter() {
            {
                // create schema
                let sql = format!("create schema test_catalog_sql.{}", np.namespace);
                let df = sc.sql(&sql).await.unwrap();
                df.collect().await.unwrap();
                let ret = client
                    .get_namespace_by_namespace(&np.namespace)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(np.namespace, ret.namespace);
            }
            for t in tables {
                client.create_table(t.clone()).await.unwrap();
                let lakesoul_table = LakeSoulTable::for_namespace_and_name(
                    &np.namespace,
                    &t.table_name,
                    Some(client.clone()),
                )
                .await
                .unwrap();
                lakesoul_table.execute_upsert(batch.clone()).await.unwrap();
            }
        }
        // Tables above are written directly through the metadata client, bypassing
        // the registered catalog's write-through refresh. Refresh that exact
        // snapshot before SHOW COLUMNS reads information_schema from it.
        catalog.snapshot().refresh().await.unwrap();
        for (np, tables) in data.iter() {
            let schema = LakeSoulNamespace::new(
                client.clone(),
                provider_options.clone(),
                &np.namespace,
            );
            // Listing methods answer from the catalog snapshot.
            schema.refresh().await.unwrap();
            let names = schema.table_names();
            debug!("{names:?}");
            assert_eq!(names.len(), tables.len());
            for name in names {
                {
                    // test show columns
                    let q = format!(
                        "show columns from test_catalog_sql.{}.{}",
                        np.namespace, name
                    );
                    let df = sc.sql(&q).await.unwrap();
                    let record = df.collect().await.unwrap();
                    assert!(!record.is_empty());
                }
                {
                    // test select; no ORDER BY, so rows arrive in lane order
                    let q = format!(
                        "select * from test_catalog_sql.{}.{}",
                        np.namespace, name
                    );
                    let df = sc.sql(&q).await.unwrap();
                    let record = df.collect().await.unwrap();
                    assert_batches_sorted_eq!(expected, &record);
                }
                {
                    // drop table
                    let sql =
                        format!("drop table test_catalog_sql.{}.{}", np.namespace, name);
                    let df = sc.sql(&sql).await.unwrap();
                    assert!(df.collect().await.is_ok())
                }
            }
        }
    });
}

#[test]
fn test_catalog_sql_partitioned_insert_column_order() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let sc = create_lakesoul_session_ctx(client, &CoreArgs::default()).unwrap();

        let rng = &mut rand::rng();
        let namespace = format!("issue_758_{}", rng.random::<u32>());
        let table_name = format!("test_{}", rng.random::<u32>());
        let table_path = format!(
            "file://{}/test_data/{}/{}",
            env::current_dir()
                .unwrap_or(env::temp_dir())
                .to_str()
                .unwrap(),
            namespace,
            table_name
        );

        let create_schema = format!("create schema lakesoul.{namespace}");
        sc.sql(&create_schema)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let create_table = format!(
            "CREATE EXTERNAL TABLE lakesoul.{namespace}.{table_name} (
                c1 VARCHAR NOT NULL,
                c2 INT NOT NULL,
                c3 DOUBLE
            )
            STORED AS LAKESOUL
            PARTITIONED BY (c2)
            LOCATION '{table_path}'"
        );
        sc.sql(&create_table)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let insert_sql = format!(
            "INSERT INTO lakesoul.{namespace}.{table_name} VALUES
                ('test', 1, 1.0),
                ('hello', 2, 2.5)"
        );
        sc.sql(&insert_sql).await.unwrap().collect().await.unwrap();

        let select_all_sql =
            format!("SELECT * FROM lakesoul.{namespace}.{table_name} ORDER BY c1");
        let select_all = sc
            .sql(&select_all_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+-------+----+-----+",
                "| c1    | c2 | c3  |",
                "+-------+----+-----+",
                "| hello | 2  | 2.5 |",
                "| test  | 1  | 1.0 |",
                "+-------+----+-----+",
            ],
            &select_all
        );

        let projected_sql =
            format!("SELECT c1, c3 FROM lakesoul.{namespace}.{table_name} ORDER BY c1");
        let projected = sc
            .sql(&projected_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+-------+-----+",
                "| c1    | c3  |",
                "+-------+-----+",
                "| hello | 2.5 |",
                "| test  | 1.0 |",
                "+-------+-----+",
            ],
            &projected
        );

        let partition_only_sql =
            format!("SELECT c2 FROM lakesoul.{namespace}.{table_name} ORDER BY c2");
        let partition_only = sc
            .sql(&partition_only_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        #[rustfmt::skip]
        let expected = [
            "+----+",
            "| c2 |",
            "+----+",
            "| 1  |",
            "| 2  |",
            "+----+",
        ];
        assert_batches_eq!(&expected, &partition_only);

        let reordered_sql =
            format!("SELECT c3, c2 FROM lakesoul.{namespace}.{table_name} ORDER BY c3");
        let reordered = sc
            .sql(&reordered_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+-----+----+",
                "| c3  | c2 |",
                "+-----+----+",
                "| 1.0 | 1  |",
                "| 2.5 | 2  |",
                "+-----+----+",
            ],
            &reordered
        );

        let filter_sql = format!(
            "SELECT c1, c2, c3 FROM lakesoul.{namespace}.{table_name} WHERE c2 = 1"
        );
        let filtered = sc.sql(&filter_sql).await.unwrap().collect().await.unwrap();
        assert_batches_eq!(
            &[
                "+------+----+-----+",
                "| c1   | c2 | c3  |",
                "+------+----+-----+",
                "| test | 1  | 1.0 |",
                "+------+----+-----+",
            ],
            &filtered
        );

        let select_star_filter_sql =
            format!("SELECT * FROM lakesoul.{namespace}.{table_name} WHERE c2 = 2");
        let select_star_filtered = sc
            .sql(&select_star_filter_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+-------+----+-----+",
                "| c1    | c2 | c3  |",
                "+-------+----+-----+",
                "| hello | 2  | 2.5 |",
                "+-------+----+-----+",
            ],
            &select_star_filtered
        );

        let show_columns_sql =
            format!("show columns from lakesoul.{namespace}.{table_name}");
        let show_columns = sc
            .sql(&show_columns_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let column_names = show_columns
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("column_name")
                    .into_iter()
                    .flat_map(|column| {
                        let array =
                            column.as_any().downcast_ref::<StringArray>().unwrap();
                        (0..array.len())
                            .map(|idx| array.value(idx).to_string())
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            column_names,
            vec!["c1".to_string(), "c2".to_string(), "c3".to_string()]
        );
    });
}

#[test]
fn test_all_cases() {
    test_catalog_api();
    test_catalog_sql();
    test_catalog_sql_partitioned_insert_column_order();
}

/// Regression test for a silent data-loss bug: when inserting into a table that
/// uses the LakeSoul hash sink (primary keys and/or range partitions), the
/// planner wrapped the query plan in a `SortExec` that collapsed its input to a
/// single partition. Only the first partition of a multi-partition source was
/// therefore written. The TPC-H table functions are a convenient multi-partition
/// source (`num_parts = 4` below).
#[test]
fn test_insert_from_multi_partition_source_keeps_all_rows() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let sc = create_lakesoul_session_ctx(client, &CoreArgs::default()).unwrap();
        crate::tpch::register_tpch_udtfs(&sc).unwrap();

        let rng = &mut rand::rng();
        let namespace = format!("multi_part_{}", rng.random::<u32>());
        let table_name = format!("supplier_{}", rng.random::<u32>());
        let table_path = format!(
            "file://{}/test_data/{}/{}",
            env::current_dir()
                .unwrap_or(env::temp_dir())
                .to_str()
                .unwrap(),
            namespace,
            table_name
        );

        sc.sql(&format!("create schema lakesoul.{namespace}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sc.sql(&format!(
            "CREATE EXTERNAL TABLE lakesoul.{namespace}.{table_name} (
                s_suppkey BIGINT NOT NULL,
                s_name STRING NOT NULL,
                s_address STRING NOT NULL,
                s_nationkey BIGINT NOT NULL,
                s_phone STRING NOT NULL,
                s_acctbal DECIMAL(15,2) NOT NULL,
                s_comment STRING NOT NULL,
                PRIMARY KEY (s_suppkey)
            )
            STORED AS LAKESOUL
            OPTIONS ('hashBucketNum' '4')
            LOCATION '{table_path}'"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        // TPC-H SF 0.1 has 1000 suppliers, generated across 4 partitions.
        sc.sql(&format!(
            "INSERT OR REPLACE INTO lakesoul.{namespace}.{table_name} \
             SELECT * FROM tpch_supplier(0.1, 4)"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        let batches = sc
            .sql(&format!(
                "SELECT COUNT(*) AS c FROM lakesoul.{namespace}.{table_name}"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        #[rustfmt::skip]
        assert_batches_eq!(
               ["+------+",
                "| c    |",
                "+------+",
                "| 1000 |",
                "+------+"],
            &batches
        );
    });
}

/// A query that reads only the *second* of a table's two partition columns.
///
/// The scan pairs a file's partition values with the partition columns it
/// declares by index, so a projection that drops a leading partition column
/// must not shift the values of the ones behind it.
#[test]
fn test_catalog_sql_projection_keeps_partition_values_aligned() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let sc = create_lakesoul_session_ctx(client, &CoreArgs::default()).unwrap();

        let rng = &mut rand::rng();
        let namespace = format!("issue_partition_projection_{}", rng.random::<u32>());
        let table_name = format!("test_{}", rng.random::<u32>());
        let table_path = format!(
            "file://{}/test_data/{}/{}",
            env::current_dir()
                .unwrap_or(env::temp_dir())
                .to_str()
                .unwrap(),
            namespace,
            table_name
        );

        sc.sql(&format!("create schema lakesoul.{namespace}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // An append-only (no primary key) table with two partition columns.
        sc.sql(&format!(
            "CREATE EXTERNAL TABLE lakesoul.{namespace}.{table_name} (
                id INT NOT NULL,
                p1 INT NOT NULL,
                p2 INT NOT NULL
            )
            STORED AS LAKESOUL
            PARTITIONED BY (p1, p2)
            LOCATION '{table_path}'"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        sc.sql(&format!(
            "INSERT INTO lakesoul.{namespace}.{table_name} VALUES
                (1, 10, 100),
                (2, 10, 200),
                (3, 20, 100)"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        // `p1` is dropped although it precedes `p2`.
        let p2_only = sc
            .sql(&format!(
                "SELECT id, p2 FROM lakesoul.{namespace}.{table_name} ORDER BY id"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| id | p2  |",
                "+----+-----+",
                "| 1  | 100 |",
                "| 2  | 200 |",
                "| 3  | 100 |",
                "+----+-----+",
            ],
            &p2_only
        );

        let both = sc
            .sql(&format!(
                "SELECT id, p1, p2 FROM lakesoul.{namespace}.{table_name} ORDER BY id"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+----+----+-----+",
                "| id | p1 | p2  |",
                "+----+----+-----+",
                "| 1  | 10 | 100 |",
                "| 2  | 10 | 200 |",
                "| 3  | 20 | 100 |",
                "+----+----+-----+",
            ],
            &both
        );

        // A predicate on the partition column the projection drops.
        let filtered = sc
            .sql(&format!(
                "SELECT id, p2 FROM lakesoul.{namespace}.{table_name}
                 WHERE p1 = 10 ORDER BY id"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| id | p2  |",
                "+----+-----+",
                "| 1  | 100 |",
                "| 2  | 200 |",
                "+----+-----+",
            ],
            &filtered
        );
    });
}

/// A committed `data_commit_info` row carries a milliseconds timestamp, like
/// `partition_info` and the JVM writers (`System.currentTimeMillis`).  A
/// seconds value is ~1000x too small and breaks time-based watermarks.
#[test]
fn data_commit_timestamp_is_in_milliseconds() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let table_name = "data_commit_timestamp_ms";
        let _ = client.drop_table(table_name, "default").await;
        let schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let config = LakeSoulIOConfigBuilder::new().with_schema(schema).build();
        super::create_table(client.clone(), table_name, config)
            .await
            .unwrap();
        let table_id = client
            .get_table_name_id_by_table_name(table_name, "default")
            .await
            .unwrap()
            .unwrap()
            .table_id;

        let file = format!(
            "file://{}/commit-timestamp-ms.parquet",
            std::env::temp_dir().display()
        );
        let commit_id = crate::catalog::commit_data(
            client.clone(),
            table_name,
            String::new(),
            std::slice::from_ref(&file),
        )
        .await
        .unwrap();

        let info = client
            .get_single_data_commit_info(&table_id, "", &commit_id)
            .await
            .unwrap()
            .expect("committed data info");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        assert!(
            info.timestamp > 1_600_000_000_000,
            "timestamp {} is not in milliseconds",
            info.timestamp
        );
        assert!(
            (now_ms - info.timestamp).abs() < 120_000,
            "timestamp {} should be close to {now_ms}",
            info.timestamp
        );

        let _ = client.drop_table(table_name, "default").await;
    });
}

/// The vortex vector-layout table properties reach the io config the writer
/// is built from, so a table can tune the block sizes of its vector columns.
#[test]
fn vortex_write_layout_properties_reach_the_io_config() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let table_name = "vortex_layout_properties";
        let _ = client.drop_table(table_name, "default").await;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let (table_schema, schema_ipc, schema_hash) =
            schema_to_metadata_parts(schema.as_ref());
        let table_path = format!(
            "file://{}/default/{table_name}",
            env::current_dir().unwrap().to_str().unwrap()
        );
        client
            .create_table(TableInfo {
                table_id: format!("table_{table_name}"),
                table_namespace: "default".to_string(),
                pg_schema: "public".to_string(),
                table_name: table_name.to_string(),
                table_path,
                table_schema,
                table_schema_arrow_ipc: schema_ipc,
                table_schema_arrow_ipc_json_hash: schema_hash,
                properties: serde_json::to_string(&LakeSoulTableProperty {
                    hash_bucket_num: Some("1".to_string()),
                    file_format: Some("vortex".to_string()),
                    vector_index_columns: Some(
                        r#"[{"column":"value","dim":8}]"#.to_string(),
                    ),
                    vortex_row_block_size: Some("8192".to_string()),
                    vortex_data_block_target_bytes: Some("1048576".to_string()),
                    ..Default::default()
                })
                .unwrap(),
                partitions: ";id".to_string(),
                domain: "public".to_string(),
                creator: String::new(),
            })
            .await
            .unwrap();

        let table = LakeSoulTable::for_name(table_name).await.unwrap();
        let config =
            crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
                table.table_info(),
                lakesoul_common::misc::SecretMap::new(),
                lakesoul_common::misc::SecretMap::new(),
            )
            .unwrap()
            .build();
        assert_eq!(config.vortex_vector_row_block_size(), Some(8192));
        assert_eq!(
            config.vortex_vector_data_block_target_bytes(),
            Some(1_048_576)
        );
        assert_eq!(config.vortex_row_block_size(), None);
        assert_eq!(config.vortex_data_block_target_bytes(), None);

        let _ = client.drop_table(table_name, "default").await;
    });
}
