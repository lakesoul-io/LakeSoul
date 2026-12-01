// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Project-side PG catalog compatibility for RLS and column privileges.
//!
//! The pinned `datafusion-pg-catalog` already provides `pg_class`, `pg_roles`
//! and the rest of the static catalog, but it has no per-session ACL data.
//! Rather than fork it for these two features, this module:
//!
//! * installs a relation planner that wraps the stock `pg_class` scan and
//!   replaces `relrowsecurity`/`relforcerowsecurity` with session-aware UDFs;
//! * adds `pg_policy` and `pg_policies` virtual tables built from the ACL view;
//! * replaces the stock always-true `has_table_privilege` /
//!   `has_any_column_privilege` UDFs and adds `has_column_privilege`.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Column, TableReference};
use datafusion::datasource::{DefaultTableSource, MemTable};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, LogicalPlan, LogicalPlanBuilder, Projection,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableSource, TypeSignature,
    Volatility,
};
use datafusion::sql::sqlparser::ast::{ObjectName, ObjectNamePart, TableFactor};
use lakesoul_metadata::acl::{ColumnPrivilegeKind, PolicyCommand, PolicyRole};

use crate::policy_rules::PolicySession;

/// Register the session-aware privilege UDFs. `register_udf` replaces the
/// fork's same-named stubs.
pub(crate) fn register_udfs(
    context: &datafusion::prelude::SessionContext,
    policy: Option<Arc<PolicySession>>,
) {
    context.register_udf(ScalarUDF::from(PgClassRls::new(
        "lakesoul_pg_relrowsecurity",
        policy.clone(),
        false,
    )));
    context.register_udf(ScalarUDF::from(PgClassRls::new(
        "lakesoul_pg_relforcerowsecurity",
        policy.clone(),
        true,
    )));
    context.register_udf(ScalarUDF::from(PgPrivilege::new(
        "has_table_privilege",
        PrivilegeScope::Table,
        policy.clone(),
    )));
    context.register_udf(ScalarUDF::from(PgPrivilege::new(
        "has_any_column_privilege",
        PrivilegeScope::AnyColumn,
        policy.clone(),
    )));
    context.register_udf(ScalarUDF::from(PgPrivilege::new(
        "has_column_privilege",
        PrivilegeScope::Column,
        policy,
    )));
    context.register_udf(ScalarUDF::from(PgGetExprPassthrough));
}

/// `pg_class.relrowsecurity` / `relforcerowsecurity` for the current session.
#[derive(Debug)]
struct PgClassRls {
    name: &'static str,
    policy: Option<Arc<PolicySession>>,
    forced: bool,
}

impl PgClassRls {
    fn new(name: &'static str, policy: Option<Arc<PolicySession>>, forced: bool) -> Self {
        Self {
            name,
            policy,
            forced,
        }
    }
}

impl PartialEq for PgClassRls {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.forced == other.forced
            && match (&self.policy, &other.policy) {
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for PgClassRls {}

impl std::hash::Hash for PgClassRls {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.forced.hash(state);
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgClassRls {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Utf8], Volatility::Stable)
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let names = args.args[0].clone().into_array(args.number_rows)?;
        let names = names
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "relation RLS check requires a text relation name".to_string(),
                )
            })?;
        let mut values = Vec::with_capacity(args.number_rows);
        for index in 0..args.number_rows {
            if names.is_null(index) {
                values.push(false);
                continue;
            }
            let value = match &self.policy {
                Some(policy) => policy
                    .acl
                    .view()
                    .table_access(&policy.database, names.value(index))
                    .map(|access| {
                        if self.forced {
                            access.rls_forced
                        } else {
                            access.rls_enabled
                        }
                    })
                    .unwrap_or(false),
                None => false,
            };
            values.push(value);
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(values))))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum PrivilegeScope {
    Table,
    AnyColumn,
    Column,
}

/// `has_table_privilege`, `has_any_column_privilege` and
/// `has_column_privilege`, evaluated against the session's ACL view.
#[derive(Debug)]
struct PgPrivilege {
    name: &'static str,
    scope: PrivilegeScope,
    policy: Option<Arc<PolicySession>>,
}

impl PgPrivilege {
    fn new(
        name: &'static str,
        scope: PrivilegeScope,
        policy: Option<Arc<PolicySession>>,
    ) -> Self {
        Self {
            name,
            scope,
            policy,
        }
    }
}

impl PartialEq for PgPrivilege {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.scope == other.scope
            && match (&self.policy, &other.policy) {
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for PgPrivilege {}

impl std::hash::Hash for PgPrivilege {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.scope.hash(state);
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgPrivilege {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        static TABLE_SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::one_of(
                    vec![
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::Utf8,
                            DataType::Utf8,
                        ]),
                    ],
                    Volatility::Stable,
                )
            });
        static COLUMN_SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::one_of(
                    vec![
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::Utf8,
                            DataType::Utf8,
                        ]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::Utf8,
                            DataType::Utf8,
                            DataType::Utf8,
                        ]),
                    ],
                    Volatility::Stable,
                )
            });
        match self.scope {
            PrivilegeScope::Table | PrivilegeScope::AnyColumn => &TABLE_SIGNATURE,
            PrivilegeScope::Column => &COLUMN_SIGNATURE,
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let arrays: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|value| value.clone().into_array(args.number_rows))
            .collect::<DFResult<_>>()?;
        let strings: Vec<&StringArray> = arrays
            .iter()
            .map(|array| {
                array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "{} requires text arguments",
                        self.name
                    ))
                })
            })
            .collect::<DFResult<_>>()?;
        let mut values = Vec::with_capacity(args.number_rows);
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                values.push(false);
                continue;
            }
            let (user, table, column, privilege) = match self.scope {
                PrivilegeScope::Table | PrivilegeScope::AnyColumn => {
                    if strings.len() == 2 {
                        (None, strings[0].value(index), None, strings[1].value(index))
                    } else {
                        (
                            Some(strings[0].value(index)),
                            strings[1].value(index),
                            None,
                            strings[2].value(index),
                        )
                    }
                }
                PrivilegeScope::Column => {
                    if strings.len() == 3 {
                        (
                            None,
                            strings[0].value(index),
                            Some(strings[1].value(index)),
                            strings[2].value(index),
                        )
                    } else {
                        (
                            Some(strings[0].value(index)),
                            strings[1].value(index),
                            Some(strings[2].value(index)),
                            strings[3].value(index),
                        )
                    }
                }
            };
            values.push(self.allows(user, table, column, privilege));
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(values))))
    }
}

impl PgPrivilege {
    fn allows(
        &self,
        user: Option<&str>,
        table: &str,
        column: Option<&str>,
        privilege: &str,
    ) -> bool {
        let Some(policy) = &self.policy else {
            // No --rbac session: keep the stock "full access" behaviour.
            return true;
        };
        if user.is_some_and(|user| user != policy.user) {
            return false;
        }
        let table_name = table.rsplit('.').next().unwrap_or(table);
        let view = policy.acl.view();
        let Some(access) = view.table_access(&policy.database, table_name) else {
            return false;
        };
        let privilege = privilege.to_ascii_uppercase();
        match (self.scope, column) {
            (PrivilegeScope::Table, _) => match privilege.as_str() {
                "SELECT" => access.privilege.can_read(),
                "INSERT" | "UPDATE" | "DELETE" | "TRUNCATE" | "ALL" => {
                    access.privilege.can_write()
                }
                "REFERENCES" => false,
                _ => false,
            },
            (PrivilegeScope::AnyColumn, _) => match privilege.as_str() {
                "SELECT" => access.can_select_any(),
                "INSERT" => access.privilege.can_write() || access.columns.any_insert(),
                "UPDATE" => access.privilege.can_write() || access.columns.any_update(),
                "ALL" => access.privilege.can_write() || !access.columns.is_empty(),
                _ => false,
            },
            (PrivilegeScope::Column, Some(column)) => {
                let kind = match privilege.as_str() {
                    "SELECT" => ColumnPrivilegeKind::Select,
                    "INSERT" => ColumnPrivilegeKind::Insert,
                    "UPDATE" => ColumnPrivilegeKind::Update,
                    _ => return false,
                };
                access.column_allowed(column, kind)
            }
            (PrivilegeScope::Column, None) => false,
        }
    }
}

/// `pg_get_expr(text, oid)` over our text-form policy expressions.
///
/// The stock UDF returns an empty string; policy ``qual``/``with_check``
/// columns are already text, so passing the first argument through is the
/// useful catalog behaviour.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgGetExprPassthrough;

impl ScalarUDFImpl for PgGetExprPassthrough {
    fn name(&self) -> &str {
        "pg_get_expr"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::one_of(
                    vec![
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::Int32]),
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::UInt32]),
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::Int64]),
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::UInt64]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::Int32,
                            DataType::Boolean,
                        ]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::UInt32,
                            DataType::Boolean,
                        ]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::Int64,
                            DataType::Boolean,
                        ]),
                        TypeSignature::Exact(vec![
                            DataType::Utf8,
                            DataType::UInt64,
                            DataType::Boolean,
                        ]),
                    ],
                    Volatility::Stable,
                )
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let values = args.args[0].clone().into_array(args.number_rows)?;
        let values = values
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "pg_get_expr requires a text expression".to_string(),
                )
            })?;
        let mut builder = datafusion::arrow::array::StringBuilder::new();
        for index in 0..args.number_rows {
            if values.is_null(index) {
                builder.append_null();
            } else {
                builder.append_value(values.value(index));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Relation planner for the virtual RLS catalog tables.
#[derive(Debug)]
pub(crate) struct PgCatalogAclPlanner {
    policy: Arc<PolicySession>,
}

impl PgCatalogAclPlanner {
    pub(crate) fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

impl RelationPlanner for PgCatalogAclPlanner {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DFResult<RelationPlanning> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &relation
        else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let Some(parts) = object_parts(name) else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let table = parts.last().copied().unwrap_or_default();
        let in_pg_catalog =
            parts.len() == 1 || parts.first().is_some_and(|part| *part == "pg_catalog");
        if !in_pg_catalog {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }

        match table {
            "pg_class" => {
                let table_ref = TableReference::Partial {
                    schema: "pg_catalog".into(),
                    table: "pg_class".into(),
                };
                let source = context
                    .context_provider()
                    .get_table_source(table_ref.clone())?;
                let plan = pg_class_plan(source, table_ref, &self.policy)?;
                Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan,
                    alias.clone(),
                ))))
            }
            "pg_policy" | "pg_policies" => {
                let table_ref = TableReference::Partial {
                    schema: "pg_catalog".into(),
                    table: table.into(),
                };
                let plan =
                    policy_table_plan(&self.policy, table_ref, table == "pg_policy")?;
                Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan,
                    alias.clone(),
                ))))
            }
            _ => Ok(RelationPlanning::Original(Box::new(relation))),
        }
    }
}

fn object_parts(name: &ObjectName) -> Option<Vec<&str>> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(ident.value.as_str()),
            _ => None,
        })
        .collect()
}

/// Wrap the stock `pg_class` scan so the two RLS columns come from the
/// connection's ACL view.
fn pg_class_plan(
    source: Arc<dyn TableSource>,
    table_ref: TableReference,
    policy: &Arc<PolicySession>,
) -> DFResult<LogicalPlan> {
    let scan = LogicalPlanBuilder::scan(table_ref, source, None)?.build()?;
    let schema = scan.schema().clone();
    let rls = Arc::new(ScalarUDF::from(PgClassRls::new(
        "lakesoul_pg_relrowsecurity",
        Some(Arc::clone(policy)),
        false,
    )));
    let forced = Arc::new(ScalarUDF::from(PgClassRls::new(
        "lakesoul_pg_relforcerowsecurity",
        Some(Arc::clone(policy)),
        true,
    )));
    let mut expressions = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let expression = match field.name().as_str() {
            "relrowsecurity" => DfExpr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction::new_udf(
                    Arc::clone(&rls),
                    vec![DfExpr::Column(Column::new_unqualified("relname"))],
                ),
            )
            .alias("relrowsecurity"),
            "relforcerowsecurity" => DfExpr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction::new_udf(
                    Arc::clone(&forced),
                    vec![DfExpr::Column(Column::new_unqualified("relname"))],
                ),
            )
            .alias("relforcerowsecurity"),
            _ => DfExpr::Column(Column::new_unqualified(field.name())),
        };
        expressions.push(expression);
    }
    let projection = LogicalPlan::Projection(Projection::try_new_with_schema(
        expressions,
        Arc::new(scan),
        schema,
    )?);
    LogicalPlanBuilder::from(projection)
        .alias(TableReference::Partial {
            schema: "pg_catalog".into(),
            table: "pg_class".into(),
        })?
        .build()
}

/// Build `pg_policy` (the table psql reads) or `pg_policies` (the text view).
fn policy_table_plan(
    policy: &PolicySession,
    table_ref: TableReference,
    pg_policy: bool,
) -> DFResult<LogicalPlan> {
    let view = policy.acl.view();
    let mut schemas = Vec::new();
    let mut tables = Vec::new();
    let mut names = Vec::new();
    let mut permissive = Vec::new();
    let mut roles = Vec::new();
    let mut commands = Vec::new();
    let mut quals = Vec::new();
    let mut checks = Vec::new();
    let mut relids = Vec::new();

    for access in view.tables() {
        if !access.is_visible() {
            continue;
        }
        for row in &access.policies {
            schemas.push("public".to_string());
            tables.push(access.table.clone());
            names.push(row.name.clone());
            permissive.push(row.permissive);
            roles.push(roles_text(&row.roles));
            commands.push(row.command);
            quals.push(row.using_expr.clone());
            checks.push(row.check_expr.clone());
            relids.push(0_i32);
        }
    }

    let (schema, batch) = if pg_policy {
        (
            Arc::new(Schema::new(vec![
                Field::new("polname", DataType::Utf8, false),
                Field::new("polrelid", DataType::Int32, false),
                Field::new("polcmd", DataType::Utf8, false),
                Field::new("polpermissive", DataType::Boolean, false),
                Field::new("polroles", DataType::Utf8, true),
                Field::new("polqual", DataType::Utf8, true),
                Field::new("polwithcheck", DataType::Utf8, true),
            ])),
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("polname", DataType::Utf8, false),
                    Field::new("polrelid", DataType::Int32, false),
                    Field::new("polcmd", DataType::Utf8, false),
                    Field::new("polpermissive", DataType::Boolean, false),
                    Field::new("polroles", DataType::Utf8, true),
                    Field::new("polqual", DataType::Utf8, true),
                    Field::new("polwithcheck", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(StringArray::from(names)),
                    Arc::new(Int32Array::from(relids)),
                    Arc::new(StringArray::from(
                        commands.iter().map(policy_command_char).collect::<Vec<_>>(),
                    )),
                    Arc::new(BooleanArray::from(permissive)),
                    Arc::new(StringArray::from(roles)),
                    Arc::new(StringArray::from(quals)),
                    Arc::new(StringArray::from(checks)),
                ],
            )?,
        )
    } else {
        (
            Arc::new(Schema::new(vec![
                Field::new("schemaname", DataType::Utf8, false),
                Field::new("tablename", DataType::Utf8, false),
                Field::new("policyname", DataType::Utf8, false),
                Field::new("permissive", DataType::Utf8, false),
                Field::new("roles", DataType::Utf8, true),
                Field::new("cmd", DataType::Utf8, false),
                Field::new("qual", DataType::Utf8, true),
                Field::new("with_check", DataType::Utf8, true),
            ])),
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("schemaname", DataType::Utf8, false),
                    Field::new("tablename", DataType::Utf8, false),
                    Field::new("policyname", DataType::Utf8, false),
                    Field::new("permissive", DataType::Utf8, false),
                    Field::new("roles", DataType::Utf8, true),
                    Field::new("cmd", DataType::Utf8, false),
                    Field::new("qual", DataType::Utf8, true),
                    Field::new("with_check", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(StringArray::from(schemas)),
                    Arc::new(StringArray::from(tables)),
                    Arc::new(StringArray::from(names)),
                    Arc::new(StringArray::from(
                        permissive
                            .iter()
                            .map(
                                |value| {
                                    if *value { "PERMISSIVE" } else { "RESTRICTIVE" }
                                },
                            )
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(roles)),
                    Arc::new(StringArray::from(
                        commands
                            .iter()
                            .map(|command| policy_command_name(*command))
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(quals)),
                    Arc::new(StringArray::from(checks)),
                ],
            )?,
        )
    };

    let mem = Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]])?);
    let source = Arc::new(DefaultTableSource::new(mem)) as Arc<dyn TableSource>;
    LogicalPlanBuilder::scan(table_ref.clone(), source, None)?
        .alias(table_ref)?
        .build()
}

fn roles_text(roles: &[PolicyRole]) -> Option<String> {
    if roles.is_empty() {
        Some("PUBLIC".to_string())
    } else {
        Some(
            roles
                .iter()
                .map(PolicyRole::as_str)
                .collect::<Vec<_>>()
                .join(","),
        )
    }
}

fn policy_command_char(command: &PolicyCommand) -> String {
    match command {
        PolicyCommand::All => "*",
        PolicyCommand::Select => "r",
        PolicyCommand::Insert => "a",
        PolicyCommand::Update => "w",
        PolicyCommand::Delete => "d",
    }
    .to_string()
}

fn policy_command_name(command: PolicyCommand) -> &'static str {
    match command {
        PolicyCommand::All => "ALL",
        PolicyCommand::Select => "SELECT",
        PolicyCommand::Insert => "INSERT",
        PolicyCommand::Update => "UPDATE",
        PolicyCommand::Delete => "DELETE",
    }
}
