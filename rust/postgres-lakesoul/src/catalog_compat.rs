// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Project-side PG catalog compatibility for RLS and column privileges.
//!
//! The pinned `datafusion-pg-catalog` already provides `pg_class`, `pg_roles`
//! and the rest of the static catalog, but it has no per-session ACL data.
//! Rather than fork it for these two features, this module:
//!
//! * installs a relation planner that wraps the stock `pg_class` scan,
//!   replaces `relrowsecurity`/`relforcerowsecurity` with session-aware UDFs
//!   and appends the stock table's missing `relacl`;
//! * adds `pg_policy`, `pg_policies`, `information_schema.table_privileges`
//!   and `information_schema.column_privileges` virtual tables built from the
//!   ACL view;
//! * replaces the stock always-true `has_table_privilege` /
//!   `has_any_column_privilege` UDFs and adds `has_column_privilege`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, ListBuilder, RecordBatch, StringArray,
    StringBuilder, TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion::datasource::{DefaultTableSource, MemTable};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, JoinType, LogicalPlan, LogicalPlanBuilder, Projection,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableSource, TableType,
    TypeSignature, Volatility,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::sql::sqlparser::ast::{ObjectName, ObjectNamePart, TableFactor};
use lakesoul_metadata::acl::{
    AclView, ColumnPrivilegeKind, PolicyCommand, PolicyRole, TableAccess,
};

use crate::policy_rules::PolicySession;

const PG_CATALOG: &str = "pg_catalog";
const INFORMATION_SCHEMA: &str = "information_schema";
const PUBLIC_SCHEMA: &str = "public";

/// Split a possibly schema-qualified relation name. Unqualified names follow
/// the same default as `search_path` in this endpoint: `public`.
fn split_table_name(table: &str) -> (&str, &str) {
    table
        .rsplit_once('.')
        .filter(|(schema, name)| !schema.is_empty() && !name.is_empty())
        .unwrap_or((PUBLIC_SCHEMA, table))
}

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
        policy.clone(),
    )));
    context.register_udf(ScalarUDF::from(PgSchemaPrivilege::new(policy.clone())));
    context.register_udf(ScalarUDF::from(PgClassRelacl::new(policy.clone())));
    context.register_udf(ScalarUDF::from(RoleMemberOf::new(policy)));
    context.register_udf(ScalarUDF::from(PgGetExprPassthrough));
    // psql's `\dn+`/`\d+` read comments through `obj_description`; LakeSoul has
    // no COMMENT storage, so answer NULL instead of failing the catalog query.
    context.register_udf(ScalarUDF::from(PgObjDescription));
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
                Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Stable)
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
        let schemas = args.args[1].clone().into_array(args.number_rows)?;
        let schemas =
            schemas
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "relation RLS check requires a text schema name".to_string(),
                    )
                })?;
        let mut values = Vec::with_capacity(args.number_rows);
        for index in 0..args.number_rows {
            if names.is_null(index) || schemas.is_null(index) {
                values.push(false);
                continue;
            }
            let value = match &self.policy {
                Some(policy) => {
                    let view = policy.view();
                    catalog_access(
                        &view,
                        &policy.database,
                        schemas.value(index),
                        names.value(index),
                    )
                    .map(|access| {
                        if self.forced {
                            access.rls_forced
                        } else {
                            access.rls_enabled
                        }
                    })
                    .unwrap_or(false)
                }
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
        if user.is_some_and(|user| user != policy.current_user()) {
            return false;
        }
        let (schema, table_name) = split_table_name(table);
        let view = policy.view();
        let Some(access) =
            view.table_access_in_schema(&policy.database, schema, table_name)
        else {
            return false;
        };
        let (privilege, with_grant_option) = parse_privilege_text(privilege);
        match (self.scope, column) {
            (PrivilegeScope::Table, _) => match privilege.as_str() {
                "SELECT" => {
                    access.privilege.can_read()
                        && (!with_grant_option || access.select_grant_option)
                }
                "INSERT" | "UPDATE" | "DELETE" | "TRUNCATE" => {
                    access.privilege.can_write()
                        && (!with_grant_option || access.write_grant_option)
                }
                "ALL" => {
                    access.privilege.can_write()
                        && (!with_grant_option
                            || (access.select_grant_option && access.write_grant_option))
                }
                "REFERENCES" => false,
                _ => false,
            },
            (PrivilegeScope::AnyColumn, _) => match privilege.as_str() {
                "SELECT" => {
                    access.can_select_any()
                        && (!with_grant_option
                            || access.select_grant_option
                            || access.columns.any_select_grant_option())
                }
                "INSERT" => {
                    (access.privilege.can_write() || access.columns.any_insert())
                        && (!with_grant_option
                            || access.write_grant_option
                            || access.columns.any_insert_grant_option())
                }
                "UPDATE" => {
                    (access.privilege.can_write() || access.columns.any_update())
                        && (!with_grant_option
                            || access.write_grant_option
                            || access.columns.any_update_grant_option())
                }
                "ALL" => {
                    (access.privilege.can_write() || !access.columns.is_empty())
                        && (!with_grant_option
                            || access.write_grant_option
                            || access.columns.any_grant_option())
                }
                _ => false,
            },
            (PrivilegeScope::Column, Some(column)) => {
                let kind = match privilege.as_str() {
                    "SELECT" => ColumnPrivilegeKind::Select,
                    "INSERT" => ColumnPrivilegeKind::Insert,
                    "UPDATE" => ColumnPrivilegeKind::Update,
                    _ => return false,
                };
                if with_grant_option {
                    access.column_grantable(column, kind)
                } else {
                    access.column_allowed(column, kind)
                }
            }
            (PrivilegeScope::Column, None) => false,
        }
    }
}

/// Split PostgreSQL's `SELECT WITH GRANT OPTION` spelling. The privilege name
/// is folded to upper case; whitespace between the words is flexible.
fn parse_privilege_text(value: &str) -> (String, bool) {
    let words: Vec<String> = value
        .split_whitespace()
        .map(|word| word.to_ascii_uppercase())
        .collect();
    let with_grant_option = words.len() >= 4
        && words[words.len() - 3] == "WITH"
        && words[words.len() - 2] == "GRANT"
        && words[words.len() - 1] == "OPTION";
    let privilege = if with_grant_option {
        words[..words.len() - 3].join(" ")
    } else {
        words.join(" ")
    };
    (privilege, with_grant_option)
}

/// `has_schema_privilege`, evaluated against schema ownership and the
/// namespace privilege.
#[derive(Debug)]
struct PgSchemaPrivilege {
    policy: Option<Arc<PolicySession>>,
}

impl PgSchemaPrivilege {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }

    fn allows(&self, user: Option<&str>, schema: &str, privilege: &str) -> bool {
        let Some(policy) = &self.policy else {
            // No --rbac session: keep the stock "full access" behaviour.
            return true;
        };
        if user.is_some_and(|user| user != policy.current_user()) {
            return false;
        }
        if matches!(
            schema.to_ascii_lowercase().as_str(),
            "pg_catalog" | "information_schema"
        ) {
            return true;
        }
        let view = policy.view();
        let Some(access) = view.schema_access(&policy.database, schema) else {
            return false;
        };
        match privilege.to_ascii_uppercase().as_str() {
            "USAGE" => access.can_use,
            "CREATE" => access.can_create,
            "ALL" => access.can_use && access.can_create,
            _ => false,
        }
    }
}

impl PartialEq for PgSchemaPrivilege {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for PgSchemaPrivilege {}

impl std::hash::Hash for PgSchemaPrivilege {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgSchemaPrivilege {
    fn name(&self) -> &str {
        "has_schema_privilege"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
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
        &SIGNATURE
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
                    DataFusionError::Plan(
                        "has_schema_privilege requires text arguments".to_string(),
                    )
                })
            })
            .collect::<DFResult<_>>()?;
        let mut values = Vec::with_capacity(args.number_rows);
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                values.push(false);
                continue;
            }
            let (user, schema, privilege) = if strings.len() == 2 {
                (None, strings[0].value(index), strings[1].value(index))
            } else {
                (
                    Some(strings[0].value(index)),
                    strings[1].value(index),
                    strings[2].value(index),
                )
            };
            values.push(self.allows(user, schema, privilege));
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(values))))
    }
}

/// `pg_class.relacl` for the connection's own table-level grants.
///
/// The ACL view holds effective privileges, not PostgreSQL `aclitem[]` rows for
/// every role. Rendering the session user's entry keeps `psql \dp` and other
/// catalog clients working: a `{user=letters/grantor}` array literal, or NULL
/// when the table grants the session no table-level privilege.
#[derive(Debug)]
struct PgClassRelacl {
    policy: Option<Arc<PolicySession>>,
}

impl PgClassRelacl {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }
}

impl PartialEq for PgClassRelacl {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for PgClassRelacl {}

impl std::hash::Hash for PgClassRelacl {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgClassRelacl {
    fn name(&self) -> &str {
        "lakesoul_pg_relacl"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Stable)
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let names = args.args[0].clone().into_array(args.number_rows)?;
        let names = names
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "relation ACL lookup requires a text relation name".to_string(),
                )
            })?;
        let schemas = args.args[1].clone().into_array(args.number_rows)?;
        let schemas =
            schemas
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "relation ACL lookup requires a text schema name".to_string(),
                    )
                })?;
        let mut builder = datafusion::arrow::array::StringBuilder::new();
        for index in 0..args.number_rows {
            let value = match (&self.policy, names.is_null(index), schemas.is_null(index))
            {
                (Some(policy), false, false) => {
                    let view = policy.view();
                    catalog_access(
                        &view,
                        &policy.database,
                        schemas.value(index),
                        names.value(index),
                    )
                    .and_then(|access| relacl_text(access, &policy.current_user()))
                }
                _ => None,
            };
            match value {
                Some(value) => builder.append_value(value),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// PostgreSQL `relacl` letters for the privileges an effective grant covers.
fn relacl_text(access: &TableAccess, user: &str) -> Option<String> {
    // Owner/admin/public rights are implicit; PostgreSQL does not print a
    // grant-option star for them. Only an explicit ACL row carries one.
    let explicit = !(access.owner || access.admin || access.is_public());
    let mut letters = String::new();
    if access.privilege.can_write() {
        // a=INSERT, r=SELECT, w=UPDATE, d=DELETE, D=TRUNCATE. PostgreSQL puts
        // `*` after each letter that carries the grant option.
        for (letter, grant_option) in [
            ('a', access.write_grant_option),
            ('r', access.select_grant_option),
            ('w', access.write_grant_option),
            ('d', access.write_grant_option),
            ('D', access.write_grant_option),
        ] {
            letters.push(letter);
            if explicit && grant_option {
                letters.push('*');
            }
        }
    } else if access.privilege.can_read() {
        letters.push('r');
        if explicit && access.select_grant_option {
            letters.push('*');
        }
    } else {
        return None;
    }
    let grantor = if access.creator.is_empty() {
        user
    } else {
        &access.creator
    };
    Some(format!("{{{user}={letters}/{grantor}}}"))
}

/// `obj_description(oid[, catalog])`: comments are not stored, so NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgObjDescription;

impl ScalarUDFImpl for PgObjDescription {
    fn name(&self) -> &str {
        "obj_description"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::variadic_any(Volatility::Stable));
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
    }
}

/// `lakesoul_role_memberof(oid)`: the role names a role is a direct member
/// of. psql's `\du` spells this as an `ARRAY(SELECT ...)`, which DataFusion
/// cannot plan; the rewrite calls this scalar instead.
#[derive(Debug)]
struct RoleMemberOf {
    policy: Option<Arc<PolicySession>>,
}

impl RoleMemberOf {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }
}

impl PartialEq for RoleMemberOf {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for RoleMemberOf {}

impl std::hash::Hash for RoleMemberOf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for RoleMemberOf {
    fn name(&self) -> &str {
        "lakesoul_role_memberof"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Int32], Volatility::Stable)
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Utf8,
            true,
        ))))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let oids = args.args[0].clone().into_array(args.number_rows)?;
        let oids = oids.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
            DataFusionError::Plan(
                "role membership lookup requires an integer role OID".to_string(),
            )
        })?;
        let mut builder = ListBuilder::new(StringBuilder::new());
        for index in 0..args.number_rows {
            match (&self.policy, oids.is_null(index)) {
                (Some(policy), false) => {
                    let roles = policy.roles();
                    for role in roles.member_of(oids.value(index)) {
                        builder.values().append_value(&role.name);
                    }
                    builder.append(true);
                }
                _ => builder.append(false),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// `pg_get_expr(text, oid)` over our text-form policy expressions.
///
/// The stock UDF returns an empty string; policy `qual`/`with_check` columns
/// are already text, so passing the first argument through is the useful
/// catalog behaviour.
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

/// Rewrites the policy query psql sends for `\d <table>`, and the permissions
/// query it sends for `\dp`.
///
/// The compatibility parser's blacklist replaces psql's original policy
/// statement with an empty stub because of the `array(SELECT ...)` role
/// expansion. The ACL view already stores roles and policy expressions as
/// text, so the same projection can be expressed without the array
/// constructor. The relation OID filter is kept, with its quoted literal
/// turned into an integer.
///
/// `\dp` uses `ARRAY(SELECT ...)` twice for the column and policy columns;
/// that constructor is unsupported too. Its access-privileges column is kept
/// and the two array columns are answered as NULL.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    rewrite_policy_query(sql)
        .or_else(|| rewrite_permissions_query(sql))
        .or_else(|| rewrite_roles_query(sql))
        .or_else(|| rewrite_namespace_query(sql))
}

/// psql `\dn+`: the stock `pg_namespace.nspacl` is text, not an array, so
/// `array_to_string(nspacl, ...)` cannot be planned. Keep the same projection
/// and pass the text through; comments are answered by the
/// `obj_description` stub.
fn rewrite_namespace_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("obj_description(n.oid, 'pg_namespace')") {
        return None;
    }
    let start = lower.find("array_to_string(n.nspacl")?;
    let end = sql[start..].find(')')? + start;
    let mut rewritten = String::with_capacity(sql.len());
    rewritten.push_str(&sql[..start]);
    rewritten.push_str("n.nspacl");
    rewritten.push_str(&sql[end + 1..]);
    Some(rewritten)
}

/// psql `\du`: the membership column is an `ARRAY(SELECT ...)` over
/// `pg_auth_members`, which DataFusion cannot plan. The role directory is not
/// part of the ACL model yet, so answer the column as NULL and keep every
/// other projection (including `rolvaliduntil` and `rolbypassrls`).
fn rewrite_roles_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("array(select b.rolname")
        || !lower.contains("pg_catalog.pg_auth_members m")
        || !lower.contains("from pg_catalog.pg_roles r")
    {
        return None;
    }
    let start = lower.find("array(select")?;
    let marker = "as memberof";
    let end = lower[start..].find(marker)? + start;
    let after = end + marker.len();
    Some(format!(
        "{}lakesoul_role_memberof(r.oid) AS memberof{}",
        &sql[..start],
        &sql[after..]
    ))
}

fn rewrite_policy_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    // Match psql's statement, not just any query over `pg_policy`: the
    // replacement supplies its own projection.
    if !lower.contains("array(select rolname")
        || !lower.contains("pol.polroles = '{0}'")
        || !lower.contains("pg_catalog.pg_get_expr(pol.polqual")
    {
        return None;
    }
    let marker = "from pg_catalog.pg_policy pol";
    let start = lower.find("select pol.polname")?;
    let position = lower.find(marker)?;
    if start >= position {
        return None;
    }
    let tail = &sql[position + marker.len()..];
    Some(format!(
        "{}SELECT pol.polname, pol.polpermissive, \
         CASE WHEN pol.polroles = 'PUBLIC' THEN NULL ELSE pol.polroles END, \
         pg_catalog.pg_get_expr(pol.polqual, pol.polrelid), \
         pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid), \
         CASE pol.polcmd \
         WHEN 'r' THEN 'SELECT' \
         WHEN 'a' THEN 'INSERT' \
         WHEN 'w' THEN 'UPDATE' \
         WHEN 'd' THEN 'DELETE' \
         END AS cmd \
         {marker}{}",
        &sql[..start],
        rewrite_policy_filter(tail)
    ))
}

/// psql `\dp` / `\z`: drop the `ARRAY(SELECT ...)` column and policy columns
/// and keep the relation, access-privileges and filter columns.
fn rewrite_permissions_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("as \"access privileges\"")
        || !lower.contains("as \"column privileges\"")
    {
        return None;
    }
    let marker = "from pg_catalog.pg_class c";
    let position = lower.rfind(marker)?;
    let tail = &sql[position + marker.len()..];
    if !tail
        .to_ascii_lowercase()
        .contains("left join pg_catalog.pg_namespace n")
    {
        return None;
    }
    Some(format!(
        "SELECT n.nspname AS \"Schema\", c.relname AS \"Name\", \
         CASE c.relkind \
         WHEN 'r' THEN 'table' \
         WHEN 'v' THEN 'view' \
         WHEN 'm' THEN 'materialized view' \
         WHEN 'S' THEN 'sequence' \
         WHEN 'f' THEN 'foreign table' \
         WHEN 'p' THEN 'partitioned table' \
         END AS \"Type\", \
         CASE WHEN c.relacl IS NULL THEN '(none)' ELSE c.relacl END \
         AS \"Access privileges\", \
         NULL::TEXT AS \"Column privileges\", \
         NULL::TEXT AS \"Policies\" \
         {marker}{tail}"
    ))
}

/// `pol.polrelid = '<oid>'` -> `polrelid = <oid>`: the server's oid columns are
/// integers and its coercion rules do not accept an implicitly quoted number.
fn rewrite_policy_filter(tail: &str) -> String {
    let lower = tail.to_ascii_lowercase();
    let Some(position) = lower.find("pol.polrelid") else {
        return tail.to_string();
    };
    let after = position + "pol.polrelid".len();
    let rest = &tail[after..];
    let mut out = String::with_capacity(tail.len());
    out.push_str(&tail[..position]);
    if let Some(after_eq) = rest.trim_start().strip_prefix('=')
        && let Some(quoted) = after_eq.trim_start().strip_prefix('\'')
        && let Some(end) = quoted.find('\'')
        && !quoted[..end].is_empty()
        && quoted[..end].bytes().all(|byte| byte.is_ascii_digit())
    {
        out.push_str("polrelid = ");
        out.push_str(&quoted[..end]);
        out.push_str(&quoted[end + 1..]);
        return out;
    }
    // Unknown form (`$1`, an expression): keep it, only drop the alias.
    out.push_str("polrelid");
    out.push_str(rest);
    out
}

/// Relation planner for PostgreSQL's standard `information_schema.views`
/// columns, installed for every session (not only `--rbac`).
#[derive(Debug)]
pub(crate) struct PgCatalogViewsPlanner;

impl RelationPlanner for PgCatalogViewsPlanner {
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
        if let [INFORMATION_SCHEMA, "views"] = parts.as_slice() {
            let table_ref = TableReference::Partial {
                schema: INFORMATION_SCHEMA.into(),
                table: "views".into(),
            };
            let source = context
                .context_provider()
                .get_table_source(table_ref.clone())?;
            let plan = information_schema_views_plan(source, table_ref)?;
            return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                plan,
                alias.clone(),
            ))));
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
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

        // An unqualified name resolves through `search_path`, where
        // `pg_catalog` is implicitly searched first.
        let pg_catalog =
            parts.len() == 1 || parts.first().is_some_and(|part| *part == PG_CATALOG);
        if pg_catalog && parts.len() <= 2 {
            let table = parts.last().copied().unwrap_or_default();
            match table {
                "pg_class" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: "pg_class".into(),
                    };
                    let source = context
                        .context_provider()
                        .get_table_source(table_ref.clone())?;
                    let plan = pg_class_plan(source, table_ref, &self.policy)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_policy" | "pg_policies" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: table.into(),
                    };
                    let provider: Arc<dyn TableProvider> = Arc::new(AclPolicyTable::new(
                        Arc::clone(&self.policy),
                        table == "pg_policy",
                    ));
                    let plan = virtual_table_plan(provider, table_ref)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_roles" | "pg_auth_members" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: table.into(),
                    };
                    let provider: Arc<dyn TableProvider> = match table {
                        "pg_roles" => {
                            Arc::new(AclRolesTable::new(Arc::clone(&self.policy)))
                        }
                        _ => Arc::new(AclAuthMembersTable::new(Arc::clone(&self.policy))),
                    };
                    let plan = virtual_table_plan(provider, table_ref)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                _ => {}
            }
        }

        if let [INFORMATION_SCHEMA, table] = parts.as_slice() {
            let provider: Option<Arc<dyn TableProvider>> = match *table {
                "column_privileges" => Some(Arc::new(AclColumnPrivilegesTable::new(
                    Arc::clone(&self.policy),
                ))),
                "table_privileges" => Some(Arc::new(AclTablePrivilegesTable::new(
                    Arc::clone(&self.policy),
                ))),
                _ => None,
            };
            if let Some(provider) = provider {
                let table_ref = TableReference::Partial {
                    schema: INFORMATION_SCHEMA.into(),
                    table: (*table).into(),
                };
                let plan = virtual_table_plan(provider, table_ref)?;
                return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan,
                    alias.clone(),
                ))));
            }
        }

        Ok(RelationPlanning::Original(Box::new(relation)))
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

fn virtual_table_plan(
    provider: Arc<dyn TableProvider>,
    table_ref: TableReference,
) -> DFResult<LogicalPlan> {
    let source = Arc::new(DefaultTableSource::new(provider)) as Arc<dyn TableSource>;
    LogicalPlanBuilder::scan(table_ref.clone(), source, None)?
        .alias(table_ref)?
        .build()
}

/// PostgreSQL's `information_schema.views` shape.
///
/// DataFusion's built-in view table exposes `definition` and omits the
/// standard `view_definition` and updatability columns. Project the stock scan
/// into the PostgreSQL column set; LakeSoul views are read-only, so the
/// updatability fields are `NO` and the check option is `NONE`.
fn information_schema_views_plan(
    source: Arc<dyn TableSource>,
    table_ref: TableReference,
) -> DFResult<LogicalPlan> {
    let scan = LogicalPlanBuilder::scan(table_ref.clone(), source, None)?.build()?;
    let schema = scan.schema().clone();
    let qualifier = schema
        .iter()
        .next()
        .and_then(|(qualifier, _)| qualifier.cloned());
    let mut expressions = Vec::with_capacity(schema.fields().len() + 6);
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = Vec::new();
    for field in schema.fields() {
        let name = field.name().as_str();
        let output_name = if name == "definition" {
            "view_definition"
        } else {
            name
        };
        expressions.push(
            DfExpr::Column(Column::new(Some(table_ref.clone()), name)).alias(output_name),
        );
        fields.push((
            qualifier.clone(),
            Arc::new(Field::new(
                output_name,
                field.data_type().clone(),
                field.is_nullable(),
            )),
        ));
    }
    for (name, value) in [
        ("check_option", ScalarValue::Utf8(Some("NONE".to_string()))),
        ("is_updatable", ScalarValue::Utf8(Some("NO".to_string()))),
        (
            "is_insertable_into",
            ScalarValue::Utf8(Some("NO".to_string())),
        ),
        (
            "is_trigger_updatable",
            ScalarValue::Utf8(Some("NO".to_string())),
        ),
        (
            "is_trigger_deletable",
            ScalarValue::Utf8(Some("NO".to_string())),
        ),
        (
            "is_trigger_insertable_into",
            ScalarValue::Utf8(Some("NO".to_string())),
        ),
    ] {
        expressions.push(DfExpr::Literal(value, None).alias(name));
        fields.push((
            qualifier.clone(),
            Arc::new(Field::new(name, DataType::Utf8, false)),
        ));
    }
    let out_schema = Arc::new(DFSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )?);
    let projection = LogicalPlan::Projection(Projection::try_new_with_schema(
        expressions,
        Arc::new(scan),
        out_schema,
    )?);
    LogicalPlanBuilder::from(projection)
        .alias(table_ref)?
        .build()
}

/// The stock `pg_namespace` provider for the current session.
///
/// The SQL planner only preloads relations the query text names, so
/// `ContextProvider::get_table_source` cannot fetch `pg_namespace` while
/// rewriting a plain `pg_class` query. The catalog's dynamic table constructor
/// is synchronous, so this future is ready and does not block a runtime.
fn pg_namespace_source(policy: &Arc<PolicySession>) -> DFResult<Arc<dyn TableSource>> {
    let context = policy.session_context().ok_or_else(|| {
        DataFusionError::Plan("the session has been closed".to_string())
    })?;
    let state = context.state();
    let catalog_name = state.config_options().catalog.default_catalog.clone();
    let catalog = state.catalog_list().catalog(&catalog_name).ok_or_else(|| {
        DataFusionError::Plan(format!("catalog \"{catalog_name}\" does not exist"))
    })?;
    let schema = catalog.schema(PG_CATALOG).ok_or_else(|| {
        DataFusionError::Plan("schema \"pg_catalog\" does not exist".to_string())
    })?;
    let provider = futures::executor::block_on(schema.table("pg_namespace"))?
        .ok_or_else(|| {
            DataFusionError::Plan("relation \"pg_namespace\" does not exist".to_string())
        })?;
    Ok(Arc::new(DefaultTableSource::new(provider)))
}

/// Wrap the stock `pg_class` scan so the two RLS columns come from the
/// connection's ACL view.
fn pg_class_plan(
    source: Arc<dyn TableSource>,
    table_ref: TableReference,
    policy: &Arc<PolicySession>,
) -> DFResult<LogicalPlan> {
    let scan = LogicalPlanBuilder::scan(table_ref.clone(), source, None)?.build()?;
    let schema = scan.schema().clone();
    // `pg_class.relnamespace` is the namespace OID. Join the stock
    // `pg_namespace` relation so ACL/RLS columns are resolved for the exact
    // (schema, relname) pair; a bare relname is ambiguous when public.t and
    // marts.t both exist.
    let namespace_ref = TableReference::Partial {
        schema: PG_CATALOG.into(),
        table: "pg_namespace".into(),
    };
    let namespace_scan = LogicalPlanBuilder::scan(
        namespace_ref.clone(),
        pg_namespace_source(policy)?,
        None,
    )?
    .build()?;
    let joined = LogicalPlanBuilder::from(scan)
        .join(
            namespace_scan,
            JoinType::Inner,
            (
                vec![Column::new(Some(table_ref.clone()), "relnamespace")],
                vec![Column::new(Some(namespace_ref.clone()), "oid")],
            ),
            None,
        )?
        .build()?;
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
    let relacl = Arc::new(ScalarUDF::from(PgClassRelacl::new(Some(Arc::clone(
        policy,
    )))));
    let relname = || DfExpr::Column(Column::new(Some(table_ref.clone()), "relname"));
    let nspname = || DfExpr::Column(Column::new(Some(namespace_ref.clone()), "nspname"));
    let mut expressions = Vec::with_capacity(schema.fields().len() + 1);
    for field in schema.fields() {
        let expression = match field.name().as_str() {
            "relrowsecurity" => DfExpr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction::new_udf(
                    Arc::clone(&rls),
                    vec![relname(), nspname()],
                ),
            )
            .alias("relrowsecurity"),
            "relforcerowsecurity" => DfExpr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction::new_udf(
                    Arc::clone(&forced),
                    vec![relname(), nspname()],
                ),
            )
            .alias("relforcerowsecurity"),
            _ => DfExpr::Column(Column::new(Some(table_ref.clone()), field.name())),
        };
        expressions.push(expression);
    }
    // The stock `pg_class` has no `relacl`; append it so `psql \dp` and
    // catalog clients that read access privileges do not fail.
    let qualifier = schema
        .iter()
        .next()
        .and_then(|(qualifier, _)| qualifier.cloned());
    expressions.push(
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::clone(&relacl),
            vec![relname(), nspname()],
        ))
        .alias("relacl"),
    );
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::new(field.as_ref().clone())))
        .collect();
    fields.push((
        qualifier,
        Arc::new(Field::new("relacl", DataType::Utf8, true)),
    ));
    let out_schema = Arc::new(DFSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )?);
    let projection = LogicalPlan::Projection(Projection::try_new_with_schema(
        expressions,
        Arc::new(joined),
        out_schema,
    )?);
    LogicalPlanBuilder::from(projection)
        .alias(TableReference::Partial {
            schema: PG_CATALOG.into(),
            table: "pg_class".into(),
        })?
        .build()
}

/// Resolve one `pg_class` row to its table ACL by the exact (schema, name)
/// pair the joined `pg_namespace.nspname` reports.
fn catalog_access<'a>(
    view: &'a AclView,
    database: &str,
    schema: &str,
    table: &str,
) -> Option<&'a TableAccess> {
    view.table_access_in_schema(database, schema, table)
}

/// The tables this connection may see, in its own database only. The ACL view
/// covers every namespace the user can reach; `pg_catalog` is per database.
fn visible_access<'a>(policy: &PolicySession, view: &'a AclView) -> Vec<&'a TableAccess> {
    view.tables()
        .filter(|access| {
            access.namespace == policy.database
                && view.table_is_visible_in_schema(
                    &policy.database,
                    &access.schema,
                    &access.table,
                )
        })
        .collect()
}

fn pg_policy_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("polname", DataType::Utf8, false),
            Field::new("polrelid", DataType::Int32, false),
            Field::new("polcmd", DataType::Utf8, false),
            Field::new("polpermissive", DataType::Boolean, false),
            Field::new("polroles", DataType::Utf8, true),
            Field::new("polqual", DataType::Utf8, true),
            Field::new("polwithcheck", DataType::Utf8, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn pg_policies_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("schemaname", DataType::Utf8, false),
            Field::new("tablename", DataType::Utf8, false),
            Field::new("policyname", DataType::Utf8, false),
            Field::new("permissive", DataType::Utf8, false),
            Field::new("roles", DataType::Utf8, true),
            Field::new("cmd", DataType::Utf8, false),
            Field::new("qual", DataType::Utf8, true),
            Field::new("with_check", DataType::Utf8, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn column_privileges_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("grantor", DataType::Utf8, false),
            Field::new("grantee", DataType::Utf8, false),
            Field::new("table_catalog", DataType::Utf8, false),
            Field::new("table_schema", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("column_name", DataType::Utf8, false),
            Field::new("privilege_type", DataType::Utf8, false),
            Field::new("is_grantable", DataType::Utf8, false),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn table_privileges_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("grantor", DataType::Utf8, false),
            Field::new("grantee", DataType::Utf8, false),
            Field::new("table_catalog", DataType::Utf8, false),
            Field::new("table_schema", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("privilege_type", DataType::Utf8, false),
            Field::new("is_grantable", DataType::Utf8, false),
        ]))
    });
    Arc::clone(&SCHEMA)
}

/// `pg_policy` (the table psql reads) or `pg_policies` (the text view).
#[derive(Debug)]
struct AclPolicyTable {
    policy: Arc<PolicySession>,
    pg_policy: bool,
}

impl AclPolicyTable {
    fn new(policy: Arc<PolicySession>, pg_policy: bool) -> Self {
        Self { policy, pg_policy }
    }
}

#[async_trait]
impl TableProvider for AclPolicyTable {
    fn schema(&self) -> SchemaRef {
        if self.pg_policy {
            pg_policy_schema()
        } else {
            pg_policies_schema()
        }
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = if self.pg_policy {
            policy_batch(&self.policy, state).await?
        } else {
            policies_batch(&self.policy)?
        };
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `pg_roles` rebuilt from the metadata PostgreSQL role catalog. The stock
/// provider lives in the process-local `AuthManager` and reports OID 0 for
/// every row, so joins in psql `\du` never match.
#[derive(Debug)]
struct AclRolesTable {
    policy: Arc<PolicySession>,
}

impl AclRolesTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclRolesTable {
    fn schema(&self) -> SchemaRef {
        pg_roles_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table =
            MemTable::try_new(self.schema(), vec![vec![roles_batch(&self.policy)?]])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `pg_auth_members` rebuilt from the same role directory.
#[derive(Debug)]
struct AclAuthMembersTable {
    policy: Arc<PolicySession>,
}

impl AclAuthMembersTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclAuthMembersTable {
    fn schema(&self) -> SchemaRef {
        auth_members_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table = MemTable::try_new(
            self.schema(),
            vec![vec![auth_members_batch(&self.policy)?]],
        )?;
        table.scan(state, projection, filters, limit).await
    }
}

fn pg_roles_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("rolname", DataType::Utf8, true),
            Field::new("rolsuper", DataType::Boolean, true),
            Field::new("rolinherit", DataType::Boolean, true),
            Field::new("rolcreaterole", DataType::Boolean, true),
            Field::new("rolcreatedb", DataType::Boolean, true),
            Field::new("rolcanlogin", DataType::Boolean, true),
            Field::new("rolreplication", DataType::Boolean, true),
            Field::new("rolconnlimit", DataType::Int32, true),
            Field::new("rolpassword", DataType::Utf8, true),
            Field::new(
                "rolvaliduntil",
                DataType::Timestamp(
                    datafusion::arrow::datatypes::TimeUnit::Microsecond,
                    Some(Arc::from("UTC")),
                ),
                true,
            ),
            Field::new("rolbypassrls", DataType::Boolean, true),
            Field::new(
                "rolconfig",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("oid", DataType::Int32, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn auth_members_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, true),
            Field::new("roleid", DataType::Int32, true),
            Field::new("member", DataType::Int32, true),
            Field::new("grantor", DataType::Int32, true),
            Field::new("admin_option", DataType::Boolean, true),
            Field::new("inherit_option", DataType::Boolean, true),
            Field::new("set_option", DataType::Boolean, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn roles_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let directory = policy.roles();
    let roles = directory.roles();
    let mut names = Vec::with_capacity(roles.len());
    let mut superuser = Vec::with_capacity(roles.len());
    let mut inherit = Vec::with_capacity(roles.len());
    let mut create_role = Vec::with_capacity(roles.len());
    let mut create_db = Vec::with_capacity(roles.len());
    let mut can_login = Vec::with_capacity(roles.len());
    let mut replication = Vec::with_capacity(roles.len());
    let mut conn_limit = Vec::with_capacity(roles.len());
    let mut valid = TimestampMicrosecondBuilder::with_capacity(roles.len())
        .with_data_type(DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        ));
    let mut bypass_rls = Vec::with_capacity(roles.len());
    let mut config = ListBuilder::new(StringBuilder::new());
    let mut oids = Vec::with_capacity(roles.len());
    for role in roles {
        names.push(role.name.clone());
        superuser.push(role.superuser);
        inherit.push(role.inherit);
        create_role.push(role.create_role);
        create_db.push(role.create_db);
        can_login.push(role.can_login);
        replication.push(role.replication);
        conn_limit.push(role.conn_limit);
        match role.valid_until {
            Some(until) => valid.append_value(until.timestamp_micros()),
            None => valid.append_null(),
        }
        bypass_rls.push(role.bypass_rls);
        if role.config.is_empty() {
            config.append(false);
        } else {
            for value in &role.config {
                config.values().append_value(value);
            }
            config.append(true);
        }
        oids.push(role.oid);
    }
    let password: Vec<Option<&str>> = vec![None; roles.len()];
    RecordBatch::try_new(
        pg_roles_schema(),
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(BooleanArray::from(superuser)),
            Arc::new(BooleanArray::from(inherit)),
            Arc::new(BooleanArray::from(create_role)),
            Arc::new(BooleanArray::from(create_db)),
            Arc::new(BooleanArray::from(can_login)),
            Arc::new(BooleanArray::from(replication)),
            Arc::new(Int32Array::from(conn_limit)),
            Arc::new(StringArray::from(password)),
            Arc::new(valid.finish()),
            Arc::new(BooleanArray::from(bypass_rls)),
            Arc::new(config.finish()),
            Arc::new(Int32Array::from(oids)),
        ],
    )
    .map_err(Into::into)
}

fn auth_members_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let directory = policy.roles();
    let memberships = directory.memberships();
    let mut oids = Vec::with_capacity(memberships.len());
    let mut roles = Vec::with_capacity(memberships.len());
    let mut members = Vec::with_capacity(memberships.len());
    let mut grantors = Vec::with_capacity(memberships.len());
    let mut admin = Vec::with_capacity(memberships.len());
    let mut inherit = Vec::with_capacity(memberships.len());
    let mut set = Vec::with_capacity(memberships.len());
    for membership in memberships {
        oids.push(membership.oid);
        roles.push(membership.role_id);
        members.push(membership.member_id);
        grantors.push(membership.grantor_id);
        admin.push(membership.admin_option);
        inherit.push(true);
        set.push(true);
    }
    RecordBatch::try_new(
        auth_members_schema(),
        vec![
            Arc::new(Int32Array::from(oids)),
            Arc::new(Int32Array::from(roles)),
            Arc::new(Int32Array::from(members)),
            Arc::new(Int32Array::from(grantors)),
            Arc::new(BooleanArray::from(admin)),
            Arc::new(BooleanArray::from(inherit)),
            Arc::new(BooleanArray::from(set)),
        ],
    )
    .map_err(Into::into)
}

async fn policy_batch(
    policy: &PolicySession,
    state: &dyn Session,
) -> DFResult<RecordBatch> {
    // `polrelid` must be the same OID the stock `pg_class` reports, so psql's
    // `\d` filter (and client joins on the OID) select this table's policies.
    let oids = relation_oids(state).await?;
    let view = policy.view();
    let mut names = Vec::new();
    let mut relids = Vec::new();
    let mut commands = Vec::new();
    let mut permissive = Vec::new();
    let mut roles = Vec::new();
    let mut quals = Vec::new();
    let mut checks = Vec::new();
    for access in visible_access(policy, &view) {
        let relid = oids
            .get(&(access.schema.clone(), access.table.clone()))
            .copied()
            .unwrap_or(0);
        for row in &access.policies {
            names.push(row.name.clone());
            relids.push(relid);
            commands.push(policy_command_char(&row.command));
            permissive.push(row.permissive);
            roles.push(roles_text(&row.roles));
            quals.push(row.using_expr.clone());
            checks.push(row.check_expr.clone());
        }
    }
    RecordBatch::try_new(
        pg_policy_schema(),
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(Int32Array::from(relids)),
            Arc::new(StringArray::from(commands)),
            Arc::new(BooleanArray::from(permissive)),
            Arc::new(StringArray::from(roles)),
            Arc::new(StringArray::from(quals)),
            Arc::new(StringArray::from(checks)),
        ],
    )
    .map_err(Into::into)
}

fn policies_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let view = policy.view();
    let mut schemas = Vec::new();
    let mut tables = Vec::new();
    let mut names = Vec::new();
    let mut permissive = Vec::new();
    let mut roles = Vec::new();
    let mut commands = Vec::new();
    let mut quals = Vec::new();
    let mut checks = Vec::new();
    for access in visible_access(policy, &view) {
        for row in &access.policies {
            schemas.push(access.schema.clone());
            tables.push(access.table.clone());
            names.push(row.name.clone());
            permissive.push(row.permissive);
            roles.push(roles_text(&row.roles));
            commands.push(row.command);
            quals.push(row.using_expr.clone());
            checks.push(row.check_expr.clone());
        }
    }
    RecordBatch::try_new(
        pg_policies_schema(),
        vec![
            Arc::new(StringArray::from(schemas)),
            Arc::new(StringArray::from(tables)),
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(
                permissive
                    .iter()
                    .map(|value| if *value { "PERMISSIVE" } else { "RESTRICTIVE" })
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
    )
    .map_err(Into::into)
}

/// The OIDs the stock `pg_class` assigns to the visible relations.
///
/// There is no public name-to-OID accessor in the pinned catalog; the OID
/// cache is private. Scanning `pg_class` reads the same cache the client's
/// earlier catalog query used, so the values agree.
async fn relation_oids(state: &dyn Session) -> DFResult<HashMap<(String, String), i32>> {
    let Some(provider) = catalog_table(state, PG_CATALOG, "pg_class").await? else {
        return Ok(HashMap::new());
    };
    let Some(namespace_provider) =
        catalog_table(state, PG_CATALOG, "pg_namespace").await?
    else {
        return Ok(HashMap::new());
    };
    let table_schema = provider.schema();
    let (Ok(oid_index), Ok(name_index), Ok(namespace_index)) = (
        table_schema.index_of("oid"),
        table_schema.index_of("relname"),
        table_schema.index_of("relnamespace"),
    ) else {
        return Ok(HashMap::new());
    };
    let namespace_schema = namespace_provider.schema();
    let (Ok(namespace_oid_index), Ok(namespace_name_index)) = (
        namespace_schema.index_of("oid"),
        namespace_schema.index_of("nspname"),
    ) else {
        return Ok(HashMap::new());
    };

    let namespace_projection = vec![namespace_oid_index, namespace_name_index];
    let namespace_plan = namespace_provider
        .scan(state, Some(&namespace_projection), &[], None)
        .await?;
    let namespace_batches = collect(namespace_plan, state.task_ctx()).await?;
    let mut namespace_names = HashMap::new();
    for batch in namespace_batches {
        let (Some(oid), Some(name)) = (
            batch.column(0).as_any().downcast_ref::<Int32Array>(),
            batch.column(1).as_any().downcast_ref::<StringArray>(),
        ) else {
            continue;
        };
        for index in 0..batch.num_rows() {
            if !oid.is_null(index) && !name.is_null(index) {
                namespace_names.insert(oid.value(index), name.value(index).to_string());
            }
        }
    }

    let projection = vec![oid_index, name_index, namespace_index];
    let plan = provider.scan(state, Some(&projection), &[], None).await?;
    let batches = collect(plan, state.task_ctx()).await?;
    let mut oids = HashMap::new();
    for batch in batches {
        let (Some(oid), Some(name), Some(namespace)) = (
            batch.column(0).as_any().downcast_ref::<Int32Array>(),
            batch.column(1).as_any().downcast_ref::<StringArray>(),
            batch.column(2).as_any().downcast_ref::<Int32Array>(),
        ) else {
            continue;
        };
        for index in 0..batch.num_rows() {
            if oid.is_null(index) || name.is_null(index) || namespace.is_null(index) {
                continue;
            }
            let Some(schema) = namespace_names.get(&namespace.value(index)) else {
                continue;
            };
            oids.insert(
                (schema.clone(), name.value(index).to_string()),
                oid.value(index),
            );
        }
    }
    Ok(oids)
}

async fn catalog_table(
    state: &dyn Session,
    schema_name: &str,
    table: &str,
) -> DFResult<Option<Arc<dyn TableProvider>>> {
    let catalog_name = state.config_options().catalog.default_catalog.clone();
    let Some(catalog) = state.catalog_list().catalog(&catalog_name) else {
        return Ok(None);
    };
    let Some(schema) = catalog.schema(schema_name) else {
        return Ok(None);
    };
    schema.table(table).await
}

/// The column names of one table, as the session's catalog resolves it.
async fn table_columns(
    state: &dyn Session,
    schema_name: &str,
    table: &str,
) -> DFResult<Option<Vec<String>>> {
    let Some(provider) = catalog_table(state, schema_name, table).await? else {
        return Ok(None);
    };
    Ok(Some(
        provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
    ))
}

/// `information_schema.column_privileges` for the session's effective grants.
///
/// A table-level grant expands to every column of the relation, matching
/// PostgreSQL; explicit column grants replace that default for the columns
/// they name. Every row here is held by the connection's own user, so
/// `grantee` is that user and `grantor` the table creator when known.
#[derive(Debug)]
struct AclColumnPrivilegesTable {
    policy: Arc<PolicySession>,
}

impl AclColumnPrivilegesTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclColumnPrivilegesTable {
    fn schema(&self) -> SchemaRef {
        column_privileges_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = column_privileges_batch(&self.policy, state).await?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

async fn column_privileges_batch(
    policy: &PolicySession,
    state: &dyn Session,
) -> DFResult<RecordBatch> {
    let view = policy.view();
    let mut rows: BTreeMap<(String, String, String, String), bool> = BTreeMap::new();
    for access in visible_access(policy, &view) {
        // PostgreSQL lists column-level SELECT/INSERT/UPDATE; table-level
        // rights cover every column, and explicit grants add their columns.
        let table_privileges: &[&str] = if access.privilege.can_write() {
            &["INSERT", "SELECT", "UPDATE"]
        } else if access.privilege.can_read() {
            &["SELECT"]
        } else {
            &[]
        };
        if !table_privileges.is_empty()
            && let Some(columns) =
                table_columns(state, &access.schema, &access.table).await?
        {
            for column in columns {
                for privilege in table_privileges {
                    let grantable = match *privilege {
                        "SELECT" => access.select_grant_option,
                        _ => access.write_grant_option,
                    };
                    let key = (
                        access.schema.clone(),
                        access.table.clone(),
                        column.clone(),
                        (*privilege).to_string(),
                    );
                    *rows.entry(key).or_insert(false) |= grantable;
                }
            }
        }
        for (column, grants) in access.columns.grants() {
            for (granted, grantable, privilege) in [
                (grants.select, grants.select_grant_option, "SELECT"),
                (grants.insert, grants.insert_grant_option, "INSERT"),
                (grants.update, grants.update_grant_option, "UPDATE"),
            ] {
                if granted {
                    let key = (
                        access.schema.clone(),
                        access.table.clone(),
                        column.to_string(),
                        privilege.to_string(),
                    );
                    *rows.entry(key).or_insert(false) |= grantable;
                }
            }
        }
    }

    let mut grantors = Vec::with_capacity(rows.len());
    let mut grantees = Vec::with_capacity(rows.len());
    let mut catalogs = Vec::with_capacity(rows.len());
    let mut schemas = Vec::with_capacity(rows.len());
    let mut tables = Vec::with_capacity(rows.len());
    let mut columns = Vec::with_capacity(rows.len());
    let mut privileges = Vec::with_capacity(rows.len());
    let mut grantable = Vec::with_capacity(rows.len());
    for ((schema, table, column, privilege), is_grantable) in rows {
        let grantor = view
            .table_access_in_schema(&policy.database, &schema, &table)
            .map(|access| access.creator.clone())
            .filter(|creator| !creator.is_empty())
            .unwrap_or_else(|| policy.current_user().clone());
        grantors.push(grantor);
        grantees.push(policy.current_user().clone());
        catalogs.push(policy.database.clone());
        schemas.push(schema);
        tables.push(table);
        columns.push(column);
        privileges.push(privilege);
        grantable.push(if is_grantable { "YES" } else { "NO" }.to_string());
    }
    RecordBatch::try_new(
        column_privileges_schema(),
        vec![
            Arc::new(StringArray::from(grantors)),
            Arc::new(StringArray::from(grantees)),
            Arc::new(StringArray::from(catalogs)),
            Arc::new(StringArray::from(schemas)),
            Arc::new(StringArray::from(tables)),
            Arc::new(StringArray::from(columns)),
            Arc::new(StringArray::from(privileges)),
            Arc::new(StringArray::from(grantable)),
        ],
    )
    .map_err(Into::into)
}

/// `information_schema.table_privileges` for the session's effective grants.
///
/// Only table-level privileges appear; a user holding column grants alone is
/// listed by `column_privileges` instead, matching PostgreSQL.
#[derive(Debug)]
struct AclTablePrivilegesTable {
    policy: Arc<PolicySession>,
}

impl AclTablePrivilegesTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclTablePrivilegesTable {
    fn schema(&self) -> SchemaRef {
        table_privileges_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = table_privileges_batch(&self.policy)?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

fn table_privileges_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let view = policy.view();
    let mut rows: BTreeMap<(String, String, String), bool> = BTreeMap::new();
    for access in visible_access(policy, &view) {
        let privileges: &[&str] = if access.privilege.can_write() {
            &["DELETE", "INSERT", "SELECT", "TRUNCATE", "UPDATE"]
        } else if access.privilege.can_read() {
            &["SELECT"]
        } else {
            &[]
        };
        for privilege in privileges {
            let grantable = match *privilege {
                "SELECT" => access.select_grant_option,
                _ => access.write_grant_option,
            };
            let key = (
                access.schema.clone(),
                access.table.clone(),
                (*privilege).to_string(),
            );
            *rows.entry(key).or_insert(false) |= grantable;
        }
    }

    let mut grantors = Vec::with_capacity(rows.len());
    let mut grantees = Vec::with_capacity(rows.len());
    let mut catalogs = Vec::with_capacity(rows.len());
    let mut schemas = Vec::with_capacity(rows.len());
    let mut tables = Vec::with_capacity(rows.len());
    let mut privileges = Vec::with_capacity(rows.len());
    let mut grantable = Vec::with_capacity(rows.len());
    for ((schema, table, privilege), is_grantable) in rows {
        let grantor = view
            .table_access_in_schema(&policy.database, &schema, &table)
            .map(|access| access.creator.clone())
            .filter(|creator| !creator.is_empty())
            .unwrap_or_else(|| policy.current_user().clone());
        grantors.push(grantor);
        grantees.push(policy.current_user().clone());
        catalogs.push(policy.database.clone());
        schemas.push(schema);
        tables.push(table);
        privileges.push(privilege);
        grantable.push(if is_grantable { "YES" } else { "NO" }.to_string());
    }
    RecordBatch::try_new(
        table_privileges_schema(),
        vec![
            Arc::new(StringArray::from(grantors)),
            Arc::new(StringArray::from(grantees)),
            Arc::new(StringArray::from(catalogs)),
            Arc::new(StringArray::from(schemas)),
            Arc::new(StringArray::from(tables)),
            Arc::new(StringArray::from(privileges)),
            Arc::new(StringArray::from(grantable)),
        ],
    )
    .map_err(Into::into)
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

#[cfg(test)]
mod tests {
    use super::rewrite;

    /// The statement psql sends for one table's policies in `\d`.
    const PSQL_POLICY_QUERY: &str = "SELECT pol.polname, pol.polpermissive,
          CASE WHEN pol.polroles = '{0}' THEN NULL ELSE pg_catalog.array_to_string(array(select rolname from pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END,
          pg_catalog.pg_get_expr(pol.polqual, pol.polrelid),
          pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid),
          CASE pol.polcmd
            WHEN 'r' THEN 'SELECT'
            WHEN 'a' THEN 'INSERT'
            WHEN 'w' THEN 'UPDATE'
            WHEN 'd' THEN 'DELETE'
            END AS cmd
        FROM pg_catalog.pg_policy pol
        WHERE pol.polrelid = '16384' ORDER BY 1;";

    #[test]
    fn rewrites_the_psql_policy_query() {
        let rewritten = rewrite(PSQL_POLICY_QUERY).expect("psql policy query");
        assert!(!rewritten.contains("array(select rolname"));
        assert!(rewritten.contains("WHERE polrelid = 16384 ORDER BY 1"));
        assert!(rewritten.contains("pg_catalog.pg_get_expr(pol.polqual"));
    }

    #[test]
    fn keeps_statements_before_the_policy_query() {
        let sql = format!("SELECT 1; {PSQL_POLICY_QUERY}");
        let rewritten = rewrite(&sql).expect("batched psql policy query");
        assert!(rewritten.starts_with("SELECT 1; SELECT pol.polname"));
    }

    /// The permissions query psql sends for `\dp`.
    const PSQL_PERMISSIONS_QUERY: &str = "SELECT n.nspname as \"Schema\",
  c.relname as \"Name\",
  CASE c.relkind WHEN 'r' THEN 'table' END as \"Type\",
  CASE WHEN pg_catalog.array_length(c.relacl, 1) = 0 THEN '(none)' ELSE pg_catalog.array_to_string(c.relacl, E'\\n') END AS \"Access privileges\",
  pg_catalog.array_to_string(ARRAY(SELECT attname FROM pg_catalog.pg_attribute a WHERE attrelid = c.oid), E'\\n') AS \"Column privileges\",
  pg_catalog.array_to_string(ARRAY(SELECT polname FROM pg_catalog.pg_policy pol WHERE polrelid = c.oid), E'\\n') AS \"Policies\"
FROM pg_catalog.pg_class c
     LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r') AND c.relname = 't'
ORDER BY 1, 2;";

    #[test]
    fn rewrites_the_psql_permissions_query() {
        let rewritten = rewrite(PSQL_PERMISSIONS_QUERY).expect("psql permissions query");
        assert!(!rewritten.contains("ARRAY("));
        assert!(rewritten.contains("c.relacl IS NULL"));
        assert!(rewritten.contains("AS \"Column privileges\""));
        assert!(rewritten.contains("LEFT JOIN pg_catalog.pg_namespace n"));
        assert!(rewritten.ends_with("ORDER BY 1, 2;"));
    }

    /// The role list psql sends for `\du`.
    const PSQL_ROLES_QUERY: &str = "SELECT r.rolname, r.rolsuper, r.rolinherit,
  r.rolcreaterole, r.rolcreatedb, r.rolcanlogin,
  r.rolconnlimit, r.rolvaliduntil,
  ARRAY(SELECT b.rolname
        FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid)
        WHERE m.member = r.oid) as memberof
, r.rolreplication
, r.rolbypassrls
FROM pg_catalog.pg_roles r
WHERE r.rolname !~ '^pg_'
ORDER BY 1;";

    #[test]
    fn rewrites_the_psql_roles_query() {
        let rewritten = rewrite(PSQL_ROLES_QUERY).expect("psql roles query");
        assert!(!rewritten.to_ascii_lowercase().contains("array(select"));
        assert!(rewritten.contains("lakesoul_role_memberof(r.oid) AS memberof"));
        assert!(rewritten.contains(", r.rolreplication"));
        assert!(rewritten.contains("WHERE r.rolname !~ '^pg_'"));
        assert!(rewritten.ends_with("ORDER BY 1;"));
    }

    /// psql `\dn+`.
    const PSQL_NAMESPACE_QUERY: &str = "SELECT n.nspname AS \"Name\",
  pg_catalog.pg_get_userbyid(n.nspowner) AS \"Owner\",
  pg_catalog.array_to_string(n.nspacl, E'\\n') AS \"Access privileges\",
  pg_catalog.obj_description(n.oid, 'pg_namespace') AS \"Description\"
FROM pg_catalog.pg_namespace n
WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
ORDER BY 1;";

    #[test]
    fn rewrites_the_psql_namespace_query() {
        let rewritten = rewrite(PSQL_NAMESPACE_QUERY).expect("psql namespace query");
        assert!(
            !rewritten
                .to_ascii_lowercase()
                .contains("array_to_string(n.nspacl")
        );
        assert!(rewritten.contains("n.nspacl AS \"Access privileges\""));
        assert!(rewritten.contains("obj_description(n.oid, 'pg_namespace')"));
    }

    #[test]
    fn leaves_other_policy_queries_alone() {
        assert!(rewrite("SELECT * FROM pg_catalog.pg_policy").is_none());
        assert!(rewrite("SELECT relname FROM pg_catalog.pg_class").is_none());
        assert!(
            rewrite(
                "SELECT pol.polname FROM pg_catalog.pg_policy pol \
                 WHERE pol.polrelid = 1"
            )
            .is_none()
        );
    }
}
