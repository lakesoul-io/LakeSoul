// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Fact `LEFT JOIN` external dimension views: the external source (a foreign
//! table or an external file table) has no changelog, so the view refreshes
//! only when its keyed fact source changes and reads the external content at
//! refresh time.  An external-only change never retracts existing rows.

use std::sync::{Arc, RwLock};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::datasource::memory::MemTable;
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use lakesoul_ivm::{
    ExternalSourceResolver, ExternalSourceSpec, IVM_EXT_ID_COLUMN, IVM_ROW_KINDS_COLUMN,
    IvmRuntime, IvmSqlExecutor, IvmTable, IvmTableOptions,
};
use tempfile::tempdir;

const CHANGE_COLUMN: &str = "op";

fn table_path(dir: &tempfile::TempDir, name: &str) -> String {
    format!("file://{}", dir.path().join(name).display())
}

fn fact_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn dim_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn fact_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        fact_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

fn dim_batch(rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        dim_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .unwrap()
}

/// The per-test runtime config is process-wide: install it while one test's
/// fixture is live, so concurrent tests do not clobber each other's resolver.
/// The contract suites run with `--test-threads=1`; the lock keeps a manual
/// parallel run from interleaving the installs.
static EXTERNAL_CONFIG_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The mutable content of the fake external table.
#[derive(Debug, Default)]
struct DimState {
    batches: RwLock<Vec<RecordBatch>>,
}

impl DimState {
    fn set(&self, rows: &[(i64, &str)]) {
        *self.batches.write().unwrap() = vec![dim_batch(rows)];
    }
}

/// A resolver that answers for exactly one external table name and serves its
/// shared content through a fresh `MemTable` per scan.
#[derive(Debug)]
struct FakeResolver {
    name: String,
    unique_keys: Vec<String>,
    dim: Arc<DimState>,
}

impl ExternalSourceResolver for FakeResolver {
    fn describe<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, lakesoul_ivm::Result<Option<ExternalSourceSpec>>> {
        Box::pin(async move {
            if namespace != "default" || name != self.name {
                return Ok(None);
            }
            Ok(Some(ExternalSourceSpec {
                database: namespace.to_string(),
                name: name.to_string(),
                schema: dim_schema(),
                unique_keys: self.unique_keys.clone(),
                kind: "mem".to_string(),
                fingerprint: "test".to_string(),
            }))
        })
    }

    fn provider<'a>(
        &'a self,
        _source: &'a ExternalSourceSpec,
    ) -> BoxFuture<'a, lakesoul_ivm::Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            let batches = self.dim.batches.read().unwrap().clone();
            let batches = if batches.is_empty() {
                vec![RecordBatch::new_empty(dim_schema())]
            } else {
                batches
            };
            let table = MemTable::try_new(dim_schema(), vec![batches])
                .map_err(|error| rootcause::report!("{error}"))?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }
}

struct Fixture {
    runtime: Arc<IvmRuntime>,
    dir: tempfile::TempDir,
    fact: IvmTable,
    dim: Arc<DimState>,
    /// The local name the test's resolver answers for.
    ext_name: String,
    executor: IvmSqlExecutor,
}

impl Fixture {
    async fn cleanup(self) {
        self.runtime
            .client()
            .drop_table(&self.fact.table_name, "default")
            .await
            .unwrap();
        drop(self.dir);
    }
}

/// One runtime, one fact table and one external dimension; the tests create
/// their materialized views over them.  The runtime config is installed once
/// per fixture.
async fn setup(unique_keys: Vec<String>) -> Fixture {
    let dim = Arc::new(DimState::default());
    let ext_name = format!("ext_dim_{}", uuid::Uuid::new_v4().simple());
    let resolver = Arc::new(FakeResolver {
        name: ext_name.clone(),
        unique_keys,
        dim: Arc::clone(&dim),
    });
    let runtime = Arc::new(IvmRuntime::from_env().await.unwrap());
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ext_fact_{suffix}"),
                table_path(&dir, "fact"),
                fact_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    // The resolver rides on the executor: it scopes the statement and every
    // refresh/rebuild the statement triggers, so the test is immune to the
    // process-wide config other tests install.
    let executor = IvmSqlExecutor::with_shared_runtime(Arc::clone(&runtime))
        .with_external_source_resolver(resolver);
    Fixture {
        runtime,
        dir,
        fact,
        dim,
        ext_name,
        executor,
    }
}

impl Fixture {
    /// The user-visible MV of one external join: the view schema carries the
    /// join key, the selected payloads, the fact key and, for a non-unique
    /// join, the per-match identity column.
    async fn create_mv(&self, name: &str, unique: bool, keys: Vec<String>) -> IvmTable {
        let mut fields = vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
        ];
        if !unique {
            fields.push(Field::new(IVM_EXT_ID_COLUMN, DataType::Utf8, false));
        }
        fields.push(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false));
        fields.push(Field::new("__ivm_epoch", DataType::Int64, false));
        self.runtime
            .create_table(
                IvmTableOptions::new(
                    name.to_string(),
                    table_path(&self.dir, name),
                    Arc::new(Schema::new(fields)),
                )
                .with_primary_keys(keys),
            )
            .await
            .unwrap()
    }

    /// The `INSERT INTO` / `INSERT OVERWRITE` statements of one MV: the same
    /// select body, so the definition hash stays stable.
    fn statements(&self, mv: &IvmTable) -> (String, String) {
        let select = format!(
            "SELECT f.k, f.v, d.name FROM {} f LEFT JOIN {} d ON f.k = d.k",
            self.fact.table_name, self.ext_name,
        );
        (
            format!("INSERT INTO {} {select}", mv.table_name),
            format!("INSERT OVERWRITE INTO {} {select}", mv.table_name),
        )
    }

    async fn fact_append(&self, rows: &[(i64, &str, &str)]) {
        for row in rows {
            self.fact
                .append_batch(
                    self.runtime.client(),
                    fact_batch(std::slice::from_ref(row)),
                )
                .await
                .unwrap();
        }
    }
}

type Row = (i64, Option<String>, Option<String>, Option<String>);

/// The MV's live rows ordered by `(k, name)`; the identity column is read
/// only when the view materializes it.
async fn mv_rows(fixture: &Fixture, mv: &IvmTable) -> Vec<Row> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(fixture.runtime.table_provider(mv)))
        .unwrap();
    let columns = if mv.schema.field_with_name(IVM_EXT_ID_COLUMN).is_ok() {
        "k, v, name, __ivm_ext_id"
    } else {
        "k, v, name, CAST(NULL AS VARCHAR) AS __ivm_ext_id"
    };
    let batches = context
        .sql(&format!("select {columns} from mv order by k, name"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let index = |name: &str| schema.index_of(name).unwrap();
        let keys = batch
            .column(index("k"))
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(index("v"))
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let names = batch
            .column(index("name"))
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let identities = match batch.column(index("__ivm_ext_id")).data_type() {
            DataType::Utf8 => batch
                .column(index("__ivm_ext_id"))
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(|value| value.map(str::to_string))
                .collect::<Vec<_>>(),
            _ => vec![None; batch.num_rows()],
        };
        for (row, identity) in identities.into_iter().enumerate() {
            rows.push((
                keys.value(row),
                (!values.is_null(row)).then(|| values.value(row).to_string()),
                (!names.is_null(row)).then(|| names.value(row).to_string()),
                identity,
            ));
        }
    }
    rows
}

fn pairs(rows: Vec<Row>) -> Vec<(i64, Option<String>, Option<String>)> {
    rows.into_iter().map(|row| (row.0, row.1, row.2)).collect()
}

#[test_log::test(tokio::test)]
async fn a_unique_external_dimension_enriches_fact_changes() {
    let fixture = setup(vec!["k".to_string()]).await;
    let mv = fixture
        .create_mv(
            &format!("ivm_ext_mv_{}", uuid::Uuid::new_v4().simple()),
            true,
            vec!["k".to_string()],
        )
        .await;
    let mv_wrong_key = fixture
        .create_mv(
            &format!("ivm_ext_mvbad_{}", uuid::Uuid::new_v4().simple()),
            true,
            vec!["v".to_string()],
        )
        .await;

    fixture.dim.set(&[(1, "alpha"), (2, "beta")]);
    fixture
        .fact_append(&[(1, "v1", "insert"), (2, "v2", "insert")])
        .await;
    let (statement, rebuild) = fixture.statements(&mv);
    let execution = fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![
            (1, Some("v1".into()), Some("alpha".into())),
            (2, Some("v2".into()), Some("beta".into())),
        ]
    );

    // An external-only change does not trigger a refresh and leaves the rows.
    fixture.dim.set(&[(1, "ALPHA"), (2, "beta")]);
    let execution = fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(execution.epoch, None);
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![
            (1, Some("v1".into()), Some("alpha".into())),
            (2, Some("v2".into()), Some("beta".into())),
        ]
    );

    // A fact change re-looks up its key: that row sees the new external
    // value, the untouched row keeps the value it was written with.
    fixture.fact_append(&[(1, "v1b", "insert")]).await;
    let execution = fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(execution.epoch.is_some());
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![
            (1, Some("v1b".into()), Some("ALPHA".into())),
            (2, Some("v2".into()), Some("beta".into())),
        ]
    );

    // A fact delete retracts its row without touching the dimension.
    fixture.fact_append(&[(1, "v1b", "delete")]).await;
    fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![(2, Some("v2".into()), Some("beta".into()))]
    );

    // A rebuild reconciles every row against the current external content.
    fixture.dim.set(&[(1, "ALPHA"), (2, "BETA")]);
    let execution = fixture.executor.execute(&rebuild).await.unwrap();
    assert!(matches!(execution.action.label(), "rebuild" | "overwrite"));
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![(2, Some("v2".into()), Some("BETA".into()))]
    );

    // The target must carry the fact key: the external join rewrites the
    // pairs of each affected fact row.
    let (statement_wrong_key, _) = fixture.statements(&mv_wrong_key);
    let error = fixture
        .executor
        .execute(&statement_wrong_key)
        .await
        .unwrap_err();
    assert!(format!("{error}").contains("must be keyed by"), "{error}");

    // An external table cannot be anything but a LEFT JOIN's right side.
    let dim_table = &fixture.ext_name;
    let inner = format!(
        "INSERT INTO {} SELECT f.k, d.name FROM {} f \
         INNER JOIN {dim_table} d ON f.k = d.k",
        mv.table_name, fixture.fact.table_name,
    );
    let error = fixture.executor.execute(&inner).await.unwrap_err();
    assert!(
        format!("{error}").contains("right side of a LEFT JOIN"),
        "{error}"
    );
    let root = format!(
        "INSERT INTO {} SELECT k, name FROM {dim_table}",
        mv.table_name,
    );
    let error = fixture.executor.execute(&root).await.unwrap_err();
    assert!(
        format!("{error}").contains("right side of a LEFT JOIN"),
        "{error}"
    );

    fixture.cleanup().await;
}

#[test_log::test(tokio::test)]
async fn a_non_unique_external_dimension_keys_pairs_by_row_identity() {
    let fixture = setup(Vec::new()).await;
    let mv = fixture
        .create_mv(
            &format!("ivm_ext_mv1n_{}", uuid::Uuid::new_v4().simple()),
            false,
            vec!["k".to_string(), IVM_EXT_ID_COLUMN.to_string()],
        )
        .await;

    fixture.dim.set(&[(1, "a1"), (1, "a2"), (2, "b1")]);
    fixture
        .fact_append(&[(1, "v1", "insert"), (2, "v2", "insert")])
        .await;
    let (statement, _) = fixture.statements(&mv);
    fixture.executor.execute(&statement).await.unwrap();
    let rows = mv_rows(&fixture, &mv).await;
    assert!(rows.iter().all(|row| row.3.is_some()));
    assert_eq!(
        pairs(rows),
        vec![
            (1, Some("v1".into()), Some("a1".into())),
            (1, Some("v1".into()), Some("a2".into())),
            (2, Some("v2".into()), Some("b1".into())),
        ]
    );

    // A fact change rewrites every pair of the affected key; the dimension
    // rows are unchanged, so the identities stay stable and the pairs are
    // replaced in place.
    fixture.fact_append(&[(1, "v1b", "insert")]).await;
    fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![
            (1, Some("v1b".into()), Some("a1".into())),
            (1, Some("v1b".into()), Some("a2".into())),
            (2, Some("v2".into()), Some("b1".into())),
        ]
    );

    // A fact delete removes all pairs of the key.
    fixture.fact_append(&[(1, "v1b", "delete")]).await;
    fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![(2, Some("v2".into()), Some("b1".into()))]
    );

    // A dimension row disappearing is invisible until the fact row changes;
    // then the pair set shrinks to the remaining matches.
    fixture.dim.set(&[(1, "a2"), (2, "b1")]);
    let execution = fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(execution.epoch, None);
    fixture.fact_append(&[(2, "v2b", "insert")]).await;
    fixture.executor.execute(&statement).await.unwrap();
    assert_eq!(
        pairs(mv_rows(&fixture, &mv).await),
        vec![(2, Some("v2b".into()), Some("b1".into()))]
    );

    fixture.cleanup().await;
}
