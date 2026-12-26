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
//!   `has_any_column_privilege` UDFs and adds `has_column_privilege`;
//! * appends table/column comments to `pg_class`/`pg_attribute` and
//!   synthesizes `pg_description` from the Arrow field metadata
//!   (`spark_comment`), `table_info.properties.comment` and
//!   `pg.schemas.comment` (with `namespace.comment` for `public`).

pub(crate) mod reflection;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int32Builder, ListArray, ListBuilder,
    RecordBatch, StringArray, StringBuilder, TimestampMicrosecondBuilder,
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
    AclGranteeKind, AclView, ColumnPrivilegeKind, PolicyCommand, PolicyRole, Privilege,
    TableAccess,
};

use crate::comment::CommentCatalog;
use crate::pg_index::{
    PgClassWithIndexes, PgGetIndexDef, PgIndexCatalog, PgIndexCatalogExtension,
    PgIndexTable, PgIndexesTable,
};
use crate::policy_rules::PolicySession;
use crate::schema_catalog::SchemaCatalog;
use crate::view_catalog::ViewCatalog;

use reflection::{
    CatalogOverlay, OverlaidCatalogTable, PgTableIsVisible, VectorFunction,
};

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
    comments: Arc<CommentCatalog>,
    views: Arc<ViewCatalog>,
    indexes: Arc<PgIndexCatalog>,
    schemas: Arc<SchemaCatalog>,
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
    context.register_udf(ScalarUDF::from(PgSchemaPrivilege::new(
        policy.clone(),
        Arc::clone(&schemas),
    )));
    context.register_udf(ScalarUDF::from(PgDatabasePrivilege::new(policy.clone())));
    context.register_udf(ScalarUDF::from(PgClassRelacl::new(policy.clone())));
    context.register_udf(ScalarUDF::from(PgSchemaAcl::new(
        policy.clone(),
        Arc::clone(&schemas),
    )));
    context.register_udf(ScalarUDF::from(PgAttributeAttacl::new(policy.clone())));
    context.register_udf(ScalarUDF::from(PgClassComment::new(Arc::clone(&comments))));
    context.register_udf(ScalarUDF::from(PgAttributeComment::new(comments)));
    context.register_udf(ScalarUDF::from(PgSchemaComment::new(Arc::clone(&schemas))));
    context.register_udf(ScalarUDF::from(PgSchemaOwner(schemas)));
    context.register_udf(ScalarUDF::from(PgViewDefinition::new(Arc::clone(&views))));
    context.register_udf(ScalarUDF::from(PgViewOwner::new(Arc::clone(&views))));
    context.register_udf(ScalarUDF::from(PgGetViewDef::new(views)));
    if let Some(search_path) = crate::search_path::handle_from_context(context) {
        context.register_udf(ScalarUDF::from(PgTableIsVisible::new(
            search_path,
            Arc::clone(&indexes),
        )));
    }
    context.register_udf(ScalarUDF::from(VectorFunction::Elements));
    context.register_udf(ScalarUDF::from(VectorFunction::Subscripts));
    context.register_udf(ScalarUDF::from(PgGetIndexDef::new(indexes)));
    context.register_udf(ScalarUDF::from(PolicyRolesText::new(policy.clone())));
    context.register_udf(ScalarUDF::from(RoleMemberOf::new(policy)));
    context.register_udf(ScalarUDF::from(PgGetExprPassthrough));
    // psql's `\dn+`/`\d+` read comments through `obj_description`. The
    // catalog rewrites those calls to the `relcomment`/`attcomment` columns;
    // this stub covers a direct call that has no relation row to resolve.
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
    schemas: Arc<SchemaCatalog>,
}

impl PgSchemaPrivilege {
    fn new(policy: Option<Arc<PolicySession>>, schemas: Arc<SchemaCatalog>) -> Self {
        Self { policy, schemas }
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
        let (can_use, can_create) = if self.schemas.is_pending(schema) {
            let Some(entry) = self.schemas.pending_entry(schema) else {
                return false;
            };
            let Some(namespace_access) = view.namespace_access(&policy.database) else {
                return false;
            };
            let same_domain = entry.is_public()
                || policy.domains.iter().any(|domain| domain == &entry.domain);
            let current = policy.current_user();
            let owner =
                same_domain && !entry.creator.is_empty() && entry.creator == current;
            let admin = view.is_domain_admin(&entry.domain);
            // Published explicit grants survive staged owner changes.
            let published = view.schema_access(&policy.database, schema);
            let explicit = published.as_ref().is_some_and(|access| access.explicit);
            let usage_granted = published
                .as_ref()
                .is_some_and(|access| access.usage_granted);
            let create_granted = published
                .as_ref()
                .is_some_and(|access| access.create_granted);
            let privileged = owner || admin;
            let can_use = if explicit && !privileged && !entry.is_public() {
                namespace_access.privilege.can_read() && usage_granted
            } else {
                namespace_access.privilege.can_read()
            };
            let can_create = if entry.is_public() {
                namespace_access.privilege.can_write()
            } else if explicit {
                same_domain
                    && (privileged
                        || (create_granted && namespace_access.privilege.can_write()))
            } else {
                same_domain && privileged
            };
            (can_use, can_create)
        } else {
            let Some(access) = view.schema_access(&policy.database, schema) else {
                return false;
            };
            (access.can_use, access.can_create)
        };
        match privilege.to_ascii_uppercase().as_str() {
            "USAGE" => can_use,
            "CREATE" => can_create,
            "ALL" => can_use && can_create,
            _ => false,
        }
    }
}

impl PartialEq for PgSchemaPrivilege {
    fn eq(&self, other: &Self) -> bool {
        (match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }) && Arc::ptr_eq(&self.schemas, &other.schemas)
    }
}

impl Eq for PgSchemaPrivilege {}

impl std::hash::Hash for PgSchemaPrivilege {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
        Arc::as_ptr(&self.schemas).hash(state);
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

/// `has_database_privilege`, evaluated against the namespace ACL.
///
/// A LakeSoul namespace is a PostgreSQL database and there is no separate
/// database ACL. `CONNECT` and `TEMP` follow namespace read access, `CREATE`
/// follows namespace write (the same gate `CREATE SCHEMA` uses), and `ALL`
/// requires write. An explicit other-user argument returns false, matching the
/// other ACL-aware `has_*` functions.
#[derive(Debug)]
struct PgDatabasePrivilege {
    policy: Option<Arc<PolicySession>>,
}

impl PgDatabasePrivilege {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }

    fn allows(&self, user: Option<&str>, database: &str, privilege: &str) -> bool {
        let Some(policy) = &self.policy else {
            // No --rbac session: keep the stock "full access" behaviour.
            return true;
        };
        if user.is_some_and(|user| user != policy.current_user()) {
            return false;
        }
        let access = policy.view().namespace_privilege(database);
        match privilege.to_ascii_uppercase().as_str() {
            "CONNECT" | "TEMP" => access.can_read(),
            "CREATE" | "ALL" | "ALL PRIVILEGES" => access.can_write(),
            _ => false,
        }
    }
}

impl PartialEq for PgDatabasePrivilege {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for PgDatabasePrivilege {}

impl std::hash::Hash for PgDatabasePrivilege {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgDatabasePrivilege {
    fn name(&self) -> &str {
        "has_database_privilege"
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
                        "has_database_privilege requires text arguments".to_string(),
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
            let (user, database, privilege) = if strings.len() == 2 {
                (None, strings[0].value(index), strings[1].value(index))
            } else {
                (
                    Some(strings[0].value(index)),
                    strings[1].value(index),
                    strings[2].value(index),
                )
            };
            values.push(self.allows(user, database, privilege));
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

/// `pg_namespace.nspacl` as aclitem text for psql `\dn+`: the owner's
/// implicit entry plus every explicit `pg.schema_acl` row.
#[derive(Debug)]
struct PgSchemaAcl {
    policy: Option<Arc<PolicySession>>,
    schemas: Arc<SchemaCatalog>,
}

impl PgSchemaAcl {
    fn new(policy: Option<Arc<PolicySession>>, schemas: Arc<SchemaCatalog>) -> Self {
        Self { policy, schemas }
    }
}

impl PartialEq for PgSchemaAcl {
    fn eq(&self, other: &Self) -> bool {
        (match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }) && Arc::ptr_eq(&self.schemas, &other.schemas)
    }
}

impl Eq for PgSchemaAcl {}

impl std::hash::Hash for PgSchemaAcl {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
        Arc::as_ptr(&self.schemas).hash(state);
    }
}

impl ScalarUDFImpl for PgSchemaAcl {
    fn name(&self) -> &str {
        "lakesoul_schema_acl"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Utf8], Volatility::Stable)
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
                    "schema ACL lookup requires a text schema name".to_string(),
                )
            })?;
        let mut builder = datafusion::arrow::array::StringBuilder::new();
        for index in 0..args.number_rows {
            let value = match (&self.policy, names.is_null(index)) {
                (Some(policy), false) => {
                    let schema = names.value(index);
                    let view = policy.view();
                    view.schema_access(&policy.database, schema).map(|access| {
                        let owner = self
                            .schemas
                            .schema_owner(schema)
                            .unwrap_or_else(|| access.creator.clone());
                        nspacl_text(&access, &owner, &policy.current_user())
                    })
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

/// PostgreSQL `nspacl` letters: `U`=USAGE, `C`=CREATE, `*` after a letter
/// carrying the grant option.
fn nspacl_text(
    access: &lakesoul_metadata::acl::SchemaAccess,
    owner: &str,
    current_user: &str,
) -> String {
    let creator = if owner.is_empty() {
        current_user
    } else {
        owner
    };
    let mut entries: Vec<(String, String)> =
        vec![(creator.to_string(), format!("UC/{creator}"))];
    if access.is_public() {
        entries.push((String::new(), format!("U/{creator}")));
    }
    for grant in &access.schema_grants {
        if !grant.usage && !grant.create_priv {
            continue;
        }
        let grantee = match grant.grantee_kind {
            lakesoul_metadata::acl::AclGranteeKind::Domain => String::new(),
            lakesoul_metadata::acl::AclGranteeKind::User
            | lakesoul_metadata::acl::AclGranteeKind::Group => grant.grantee.clone(),
        };
        let mut letters = String::new();
        if grant.create_priv {
            letters.push('C');
            if grant.create_grant_option {
                letters.push('*');
            }
        }
        if grant.usage {
            letters.push('U');
            if grant.usage_grant_option {
                letters.push('*');
            }
        }
        let grantor = if grant.granted_by.is_empty() {
            creator
        } else {
            grant.granted_by.as_str()
        };
        entries.push((grantee, format!("{letters}/{grantor}")));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries.dedup();
    format!(
        "{{{}}}",
        entries
            .into_iter()
            .map(|(grantee, rest)| format!("{grantee}={rest}"))
            .collect::<Vec<_>>()
            .join(",")
    )
}

/// `pg_class` comment for one relation, read from `table_info.properties`.
#[derive(Debug)]
struct PgClassComment {
    comments: Arc<CommentCatalog>,
}

impl PgClassComment {
    fn new(comments: Arc<CommentCatalog>) -> Self {
        Self { comments }
    }
}

impl PartialEq for PgClassComment {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.comments, &other.comments)
    }
}

impl Eq for PgClassComment {}

impl std::hash::Hash for PgClassComment {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.comments).hash(state);
    }
}

impl ScalarUDFImpl for PgClassComment {
    fn name(&self) -> &str {
        "lakesoul_pg_relcomment"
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
        let schemas = args.args[0].clone().into_array(args.number_rows)?;
        let schemas =
            schemas
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "relation comment lookup requires a text schema name".to_string(),
                    )
                })?;
        let tables = args.args[1].clone().into_array(args.number_rows)?;
        let tables = tables
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "relation comment lookup requires a text relation name".to_string(),
                )
            })?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if schemas.is_null(index) || tables.is_null(index) {
                builder.append_null();
                continue;
            }
            match self
                .comments
                .table_comment(schemas.value(index), tables.value(index))
            {
                Some(comment) => builder.append_value(comment),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Schema comment for one `pg_namespace` row, read from `pg.schemas` (or the
/// namespace row for the implicit `public` schema).
#[derive(Debug)]
struct PgSchemaComment {
    schemas: Arc<SchemaCatalog>,
}

impl PgSchemaComment {
    fn new(schemas: Arc<SchemaCatalog>) -> Self {
        Self { schemas }
    }
}

impl PartialEq for PgSchemaComment {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.schemas, &other.schemas)
    }
}

impl Eq for PgSchemaComment {}

impl std::hash::Hash for PgSchemaComment {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.schemas).hash(state);
    }
}

impl ScalarUDFImpl for PgSchemaComment {
    fn name(&self) -> &str {
        "lakesoul_schema_comment"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Utf8], Volatility::Stable)
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let schemas = args.args[0].clone().into_array(args.number_rows)?;
        let schemas =
            schemas
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "schema comment lookup requires a text schema name".to_string(),
                    )
                })?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if schemas.is_null(index) {
                builder.append_null();
                continue;
            }
            match self.schemas.schema_comment(schemas.value(index)) {
                Some(comment) => builder.append_value(comment),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Schema owner for psql's `\dn+` owner column.
#[derive(Debug)]
struct PgSchemaOwner(Arc<SchemaCatalog>);

impl PartialEq for PgSchemaOwner {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for PgSchemaOwner {}

impl std::hash::Hash for PgSchemaOwner {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

impl ScalarUDFImpl for PgSchemaOwner {
    fn name(&self) -> &str {
        "lakesoul_schema_owner"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(vec![DataType::Utf8], Volatility::Stable)
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let schemas = args.args[0].clone().into_array(args.number_rows)?;
        let schemas =
            schemas
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "schema owner lookup requires a text schema name".to_string(),
                    )
                })?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if schemas.is_null(index) {
                builder.append_null();
                continue;
            }
            match self.0.schema_owner(schemas.value(index)) {
                Some(owner) => builder.append_value(owner),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// `pg_attribute` column comment, read from the field's `spark_comment`.
#[derive(Debug)]
struct PgAttributeComment {
    comments: Arc<CommentCatalog>,
}

impl PgAttributeComment {
    fn new(comments: Arc<CommentCatalog>) -> Self {
        Self { comments }
    }
}

impl PartialEq for PgAttributeComment {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.comments, &other.comments)
    }
}

impl Eq for PgAttributeComment {}

impl std::hash::Hash for PgAttributeComment {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.comments).hash(state);
    }
}

impl ScalarUDFImpl for PgAttributeComment {
    fn name(&self) -> &str {
        "lakesoul_pg_attcomment"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(
                    vec![DataType::Utf8, DataType::Utf8, DataType::Utf8],
                    Volatility::Stable,
                )
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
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
                        "column comment lookup requires text arguments".to_string(),
                    )
                })
            })
            .collect::<DFResult<_>>()?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                builder.append_null();
                continue;
            }
            match self.comments.column_comment(
                strings[0].value(index),
                strings[1].value(index),
                strings[2].value(index),
            ) {
                Some(comment) => builder.append_value(comment),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// The stored definition of one view, keyed by schema and name.
#[derive(Debug)]
struct PgViewDefinition {
    views: Arc<ViewCatalog>,
}

impl PgViewDefinition {
    fn new(views: Arc<ViewCatalog>) -> Self {
        Self { views }
    }
}

impl PartialEq for PgViewDefinition {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.views, &other.views)
    }
}

impl Eq for PgViewDefinition {}

impl std::hash::Hash for PgViewDefinition {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.views).hash(state);
    }
}

impl ScalarUDFImpl for PgViewDefinition {
    fn name(&self) -> &str {
        "lakesoul_pg_viewdef"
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
                        "view definition lookup requires text arguments".to_string(),
                    )
                })
            })
            .collect::<DFResult<_>>()?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                builder.append_null();
                continue;
            }
            match self
                .views
                .definition(strings[0].value(index), strings[1].value(index))
            {
                Some(definition) => builder.append_value(definition),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// The logical owner of one view, keyed by schema and name.
#[derive(Debug)]
struct PgViewOwner {
    views: Arc<ViewCatalog>,
}

impl PgViewOwner {
    fn new(views: Arc<ViewCatalog>) -> Self {
        Self { views }
    }
}

impl PartialEq for PgViewOwner {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.views, &other.views)
    }
}

impl Eq for PgViewOwner {}

impl std::hash::Hash for PgViewOwner {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.views).hash(state);
    }
}

impl ScalarUDFImpl for PgViewOwner {
    fn name(&self) -> &str {
        "lakesoul_pg_viewowner"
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
                        "view owner lookup requires text arguments".to_string(),
                    )
                })
            })
            .collect::<DFResult<_>>()?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                builder.append_null();
                continue;
            }
            match self
                .views
                .owner(strings[0].value(index), strings[1].value(index))
                .filter(|owner| !owner.is_empty())
            {
                Some(owner) => builder.append_value(owner),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// `pg_get_viewdef(text[, boolean])`: direct text-name calls. The OID form is
/// rewritten to `pg_class.relviewdef` (or a catalog subquery) because the
/// stock planner hands us synthetic OIDs.
#[derive(Debug)]
struct PgGetViewDef {
    views: Arc<ViewCatalog>,
}

impl PgGetViewDef {
    fn new(views: Arc<ViewCatalog>) -> Self {
        Self { views }
    }
}

impl PartialEq for PgGetViewDef {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.views, &other.views)
    }
}

impl Eq for PgGetViewDef {}

impl std::hash::Hash for PgGetViewDef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.views).hash(state);
    }
}

impl ScalarUDFImpl for PgGetViewDef {
    fn name(&self) -> &str {
        "pg_get_viewdef"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::one_of(
                    vec![
                        TypeSignature::Exact(vec![DataType::Utf8]),
                        TypeSignature::Exact(vec![DataType::Utf8, DataType::Boolean]),
                        TypeSignature::Exact(vec![DataType::Int32]),
                        TypeSignature::Exact(vec![DataType::Int32, DataType::Boolean]),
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
        let mut builder = StringBuilder::new();
        if let Some(names) = values.as_any().downcast_ref::<StringArray>() {
            for index in 0..args.number_rows {
                if names.is_null(index) {
                    builder.append_null();
                    continue;
                }
                let (schema, name) = split_table_name(names.value(index));
                match self.views.definition(schema, name) {
                    Some(definition) => builder.append_value(definition),
                    None => builder.append_null(),
                }
            }
        } else {
            for _ in 0..args.number_rows {
                // The OID overload is handled by the SQL rewrite; keep a
                // direct unresolved call NULL rather than failing.
                builder.append_null();
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// `pg_attribute.attacl` for the connection's explicit column grants.
#[derive(Debug)]
struct PgAttributeAttacl {
    policy: Option<Arc<PolicySession>>,
}

impl PgAttributeAttacl {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }
}

impl PartialEq for PgAttributeAttacl {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for PgAttributeAttacl {}

impl std::hash::Hash for PgAttributeAttacl {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PgAttributeAttacl {
    fn name(&self) -> &str {
        "lakesoul_pg_attacl"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(
                    vec![DataType::Utf8, DataType::Utf8, DataType::Utf8],
                    Volatility::Stable,
                )
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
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
                        "column ACL lookup requires text arguments".to_string(),
                    )
                })
            })
            .collect::<DFResult<_>>()?;
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if strings.iter().any(|array| array.is_null(index)) {
                builder.append_null();
                continue;
            }
            let value = match &self.policy {
                Some(policy) => {
                    let view = policy.view();
                    view.table_access_in_schema(
                        &policy.database,
                        strings[0].value(index),
                        strings[1].value(index),
                    )
                    .and_then(|access| attacl_text(access, strings[2].value(index)))
                }
                None => None,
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
    // A matching explicit row already describes the current user's access
    // (direct, group or domain-wide). Only add the implicit effective entry
    // when no explicit row applies, so an owner with grants sees the stored
    // ACL rather than a duplicate synthetic item.
    let has_applicable_grant = access.table_grants.iter().any(|grant| grant.applies);
    let mut entries: Vec<(String, String)> = Vec::new();
    if !has_applicable_grant && let Some(entry) = current_relacl_entry(access, user) {
        entries.push(entry);
    }
    for grant in &access.table_grants {
        let grantee = match grant.grantee_kind {
            // A domain-wide grant is LakeSoul's PUBLIC analogue.
            AclGranteeKind::Domain => String::new(),
            AclGranteeKind::User | AclGranteeKind::Group => grant.grantee.clone(),
        };
        let letters = table_grant_letters(
            grant.privilege,
            grant.select_grant_option,
            grant.write_grant_option,
        );
        let grantor = if grant.granted_by.is_empty() {
            if access.creator.is_empty() {
                user
            } else {
                &access.creator
            }
        } else {
            &grant.granted_by
        };
        entries.push((grantee, format!("{letters}/{grantor}")));
    }
    if entries.is_empty() {
        return None;
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries.dedup();
    Some(format!(
        "{{{}}}",
        entries
            .into_iter()
            .map(|(grantee, rest)| format!("{grantee}={rest}"))
            .collect::<Vec<_>>()
            .join(",")
    ))
}

fn current_relacl_entry(access: &TableAccess, user: &str) -> Option<(String, String)> {
    let letters = table_grant_letters(
        access.privilege,
        // Owner/admin/public rights are implicit; PostgreSQL does not print a
        // grant-option star for them.
        access.select_grant_option
            && !(access.owner || access.admin || access.is_public()),
        access.write_grant_option
            && !(access.owner || access.admin || access.is_public()),
    );
    if letters.is_empty() {
        return None;
    }
    let grantor = if access.creator.is_empty() {
        user
    } else {
        &access.creator
    };
    Some((user.to_string(), format!("{letters}/{grantor}")))
}

fn table_grant_letters(
    privilege: Privilege,
    select_grant_option: bool,
    write_grant_option: bool,
) -> String {
    let mut letters = String::new();
    if privilege.can_write() {
        // a=INSERT, r=SELECT, w=UPDATE, d=DELETE, D=TRUNCATE. PostgreSQL puts
        // `*` after each letter that carries the grant option.
        for (letter, grant_option) in [
            ('a', write_grant_option),
            ('r', select_grant_option),
            ('w', write_grant_option),
            ('d', write_grant_option),
            ('D', write_grant_option),
        ] {
            letters.push(letter);
            if grant_option {
                letters.push('*');
            }
        }
    } else if privilege.can_read() {
        letters.push('r');
        if select_grant_option {
            letters.push('*');
        }
    }
    letters
}

/// PostgreSQL `attacl` for one column: explicit column grants only.
fn attacl_text(access: &TableAccess, column: &str) -> Option<String> {
    let mut entries: Vec<(String, String)> = Vec::new();
    for grant in &access.column_grants {
        if grant.column != column {
            continue;
        }
        let grantee = match grant.grantee_kind {
            // A domain-wide grant is LakeSoul's PUBLIC analogue.
            AclGranteeKind::Domain => String::new(),
            AclGranteeKind::User | AclGranteeKind::Group => grant.grantee.clone(),
        };
        let mut letters = match grant.privilege {
            ColumnPrivilegeKind::Select => "r".to_string(),
            ColumnPrivilegeKind::Insert => "a".to_string(),
            ColumnPrivilegeKind::Update => "w".to_string(),
        };
        if grant.grant_option {
            letters.push('*');
        }
        let grantor = if grant.granted_by.is_empty() {
            if access.creator.is_empty() {
                ""
            } else {
                &access.creator
            }
        } else {
            &grant.granted_by
        };
        entries.push((grantee, format!("{letters}/{grantor}")));
    }
    if entries.is_empty() {
        return None;
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries.dedup();
    Some(format!(
        "{{{}}}",
        entries
            .into_iter()
            .map(|(grantee, rest)| format!("{grantee}={rest}"))
            .collect::<Vec<_>>()
            .join(",")
    ))
}

/// `obj_description(oid[, catalog])` fallback for a direct OID call that is
/// not part of a `pg_class`/`pg_attribute` catalog query. Table/column
/// comments are exposed as `relcomment`/`attcomment` and rewritten by
/// [`rewrite`]; this stub keeps an unresolvable direct call from failing.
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

/// `lakesoul_policy_roles_text(oid[])`: render a policy's `polroles` as the
/// comma-separated role list psql's `\d` prints. PUBLIC (OID 0) becomes NULL,
/// matching PostgreSQL's display convention.
#[derive(Debug)]
struct PolicyRolesText {
    policy: Option<Arc<PolicySession>>,
}

impl PolicyRolesText {
    fn new(policy: Option<Arc<PolicySession>>) -> Self {
        Self { policy }
    }
}

impl PartialEq for PolicyRolesText {
    fn eq(&self, other: &Self) -> bool {
        match (&self.policy, &other.policy) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for PolicyRolesText {}

impl std::hash::Hash for PolicyRolesText {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(policy) = &self.policy {
            Arc::as_ptr(policy).hash(state);
        }
    }
}

impl ScalarUDFImpl for PolicyRolesText {
    fn name(&self) -> &str {
        "lakesoul_policy_roles_text"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::one_of(
                    vec![
                        // Non-RBAC sessions use the stock `pg_policy`, whose
                        // `polroles` column is text.
                        TypeSignature::Exact(vec![DataType::Utf8]),
                        TypeSignature::Exact(vec![DataType::List(Arc::new(Field::new(
                            "item",
                            DataType::Int32,
                            true,
                        )))]),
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
        if let Some(strings) = values.as_any().downcast_ref::<StringArray>() {
            let mut builder = StringBuilder::new();
            for index in 0..args.number_rows {
                if strings.is_null(index)
                    || strings.value(index).eq_ignore_ascii_case("PUBLIC")
                {
                    builder.append_null();
                } else {
                    builder.append_value(strings.value(index));
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
        }
        let values = values.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Plan(
                "policy role rendering requires an oid array".to_string(),
            )
        })?;
        let directory = self.policy.as_ref().map(|policy| policy.roles());
        // JWT-only policy targets have no PostgreSQL role; recover their
        // names from the policies themselves so psql can still show them.
        let mut synthetic = HashMap::new();
        if let Some(policy) = &self.policy {
            let view = policy.view();
            for access in visible_access(policy, &view) {
                for row in &access.policies {
                    for role in &row.roles {
                        let name = match role {
                            PolicyRole::Public => continue,
                            PolicyRole::User { name }
                            | PolicyRole::UserInDomain { name, .. } => name,
                        };
                        synthetic
                            .entry(synthetic_policy_role_oid(name))
                            .or_insert_with(|| name.clone());
                    }
                }
            }
        }
        let mut builder = StringBuilder::new();
        for index in 0..args.number_rows {
            if values.is_null(index) {
                builder.append_null();
                continue;
            }
            let oids = values.value(index);
            let oids = oids.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                DataFusionError::Plan(
                    "policy role rendering requires integer OIDs".to_string(),
                )
            })?;
            let mut names = Vec::new();
            let mut public = false;
            for oid in oids.values() {
                if *oid == 0 {
                    public = true;
                } else if let Some(role) =
                    directory.as_ref().and_then(|roles| roles.role(*oid))
                {
                    names.push(role.name.clone());
                } else if let Some(name) = synthetic.get(oid) {
                    names.push(name.clone());
                }
            }
            if public && names.is_empty() {
                builder.append_null();
            } else {
                if public {
                    names.push("PUBLIC".to_string());
                }
                builder.append_value(names.join(","));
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
        .or_else(|| rewrite_comment_functions(sql))
}

/// Rewrite the two PostgreSQL comment functions in catalog queries to the
/// columns the `pg_class`/`pg_attribute` planners append.
///
/// psql's `\d+` calls `col_description(a.attrelid, a.attnum)` and its
/// `\dt+`/`\dv+` call `obj_description(c.oid, 'pg_class')`. The qualified
/// catalog shape is rewritten to the `attcomment`/`relcomment` columns the
/// planners append; a direct OID call is rewritten to a scalar subquery over
/// the synthesized `pg_description` table. Namespace comments use the same
/// `pg_description` rows with `classoid = pg_namespace`.
fn rewrite_comment_functions(sql: &str) -> Option<String> {
    let mut sql = sql.to_string();
    let mut changed = false;
    for (function, kind) in [
        ("col_description", CommentFunction::Column),
        ("obj_description", CommentFunction::Object),
    ] {
        let mut search_from = 0;
        while let Some(call) = find_function_call(&sql, function, search_from) {
            let Some(replacement) = comment_replacement(&call.args, kind) else {
                search_from = call.end;
                continue;
            };
            let mut next = String::with_capacity(sql.len());
            next.push_str(&sql[..call.start]);
            next.push_str(&replacement);
            next.push_str(&sql[call.end..]);
            search_from = call.start + replacement.len();
            sql = next;
            changed = true;
        }
    }
    if let Some(rewritten) = rewrite_view_function_calls(&sql) {
        sql = rewritten;
        changed = true;
    }
    // JDBC's comment reflection filters `pg_description.classoid` with the
    // unqualified `pg_class` input. The stock regclass lookup resolves an
    // unqualified name through `current_schema()` (public), so qualify the
    // catalog relation when the query actually reads `pg_description`.
    if sql.to_ascii_lowercase().contains("pg_description") {
        let qualified =
            sql.replace("'pg_class'::regclass", "'pg_catalog.pg_class'::regclass");
        if qualified != sql {
            sql = qualified;
            changed = true;
        }
    }
    changed.then_some(sql)
}

#[derive(Clone, Copy)]
enum CommentFunction {
    Column,
    Object,
}

struct FunctionCall {
    start: usize,
    end: usize,
    args: Vec<String>,
}

fn find_function_call(sql: &str, function: &str, from: usize) -> Option<FunctionCall> {
    let lower = sql.to_ascii_lowercase();
    let mut search = from.min(sql.len());
    while let Some(relative) = lower[search..].find(function) {
        let name_start = search + relative;
        let before = &lower[..name_start];
        let prefix = if before.ends_with("pg_catalog.") {
            name_start - "pg_catalog.".len()
        } else {
            name_start
        };
        // Do not match a longer identifier such as `my_col_description`.
        if prefix > 0 {
            let previous = lower[..prefix].chars().next_back();
            if previous.is_some_and(|ch| ch.is_alphanumeric() || ch == '_') {
                search = name_start + function.len();
                continue;
            }
        }
        let after_name = name_start + function.len();
        let rest = &sql[after_name..];
        let Some(open_offset) = rest.find('(') else {
            search = after_name;
            continue;
        };
        if !rest[..open_offset].trim().is_empty() {
            search = after_name;
            continue;
        }
        let open = after_name + open_offset;
        let close = matching_paren(sql, open)?;
        let args = split_function_args(&sql[open + 1..close]);
        return Some(FunctionCall {
            start: prefix,
            end: close + 1,
            args,
        });
    }
    None
}

fn matching_paren(sql: &str, open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = sql[open..].char_indices();
    while let Some((offset, ch)) = chars.next() {
        if let Some(active) = quote {
            if ch == active {
                // A doubled single quote inside a string is an escaped quote.
                if active == '\'' && sql[open + offset + 1..].starts_with(active) {
                    chars.next();
                } else {
                    quote = None;
                }
            } else if ch == '\\' && active == '\'' {
                // Backslash escapes are accepted by PostgreSQL string
                // literals; skip the next character.
                chars.next();
            }
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(open + offset);
                }
            }
            _ => {}
        }
    }
    None
}

fn split_function_args(args: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = args.char_indices();
    while let Some((offset, ch)) = chars.next() {
        if let Some(active) = quote {
            if ch == active {
                if active == '\'' && args[offset + 1..].starts_with(active) {
                    chars.next();
                } else {
                    quote = None;
                }
            } else if ch == '\\' && active == '\'' {
                chars.next();
            }
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                result.push(args[start..offset].trim().to_string());
                start = offset + ch.len_utf8();
            }
            _ => {}
        }
    }
    result.push(args[start..].trim().to_string());
    result
}

fn comment_replacement(args: &[String], kind: CommentFunction) -> Option<String> {
    match kind {
        CommentFunction::Column => {
            let [relation, column] = args else {
                return None;
            };
            // The catalog query shape: use the comment column the
            // `pg_attribute` planner already joined in.
            if let (Some(relation), Some(column)) = (
                qualified_member(relation, "attrelid"),
                qualified_member(column, "attnum"),
            ) && relation == column
            {
                return Some(format!("{relation}.attcomment"));
            }
            // A direct OID call: answer it from the synthesized
            // `pg_description` table.
            Some(format!(
                "(SELECT max(description) FROM pg_catalog.pg_description \
                 WHERE objoid = ({}) AND objsubid = ({}) \
                   AND classoid = 'pg_catalog.pg_class'::regclass)",
                args[0], args[1]
            ))
        }
        CommentFunction::Object => {
            let [object, catalog] = args else {
                return None;
            };
            let catalog = catalog
                .trim_end_matches("::regclass")
                .trim()
                .trim_matches('\'')
                .to_ascii_lowercase();
            let catalog = catalog
                .strip_prefix("pg_catalog.")
                .unwrap_or(catalog.as_str())
                .to_string();
            if catalog == "pg_namespace" {
                return Some(format!(
                    "(SELECT max(description) FROM pg_catalog.pg_description \
                     WHERE objoid = ({}) AND objsubid = 0 \
                       AND classoid = 'pg_catalog.pg_namespace'::regclass)",
                    args[0]
                ));
            }
            if catalog != "pg_class" {
                return None;
            }
            if let Some(object) = qualified_member(object, "oid") {
                return Some(format!("{object}.relcomment"));
            }
            Some(format!(
                "(SELECT max(description) FROM pg_catalog.pg_description \
                 WHERE objoid = ({}) AND objsubid = 0 \
                   AND classoid = 'pg_catalog.pg_class'::regclass)",
                args[0]
            ))
        }
    }
}

/// Rewrite `pg_get_viewdef` catalog calls.
///
/// The OID form is answered from `pg_class.relviewdef` because the view
/// definition is already projected there; a direct OID expression uses a
/// correlated aggregate subquery over the same column. Text-name calls stay
/// with the `pg_get_viewdef(text)` UDF, which reads the view catalog.
fn rewrite_view_function_calls(sql: &str) -> Option<String> {
    let mut sql = sql.to_string();
    let mut changed = false;
    let mut search_from = 0;
    while let Some(call) = find_function_call(&sql, "pg_get_viewdef", search_from) {
        let Some(replacement) = view_function_replacement(&call.args) else {
            search_from = call.end;
            continue;
        };
        let mut next = String::with_capacity(sql.len());
        next.push_str(&sql[..call.start]);
        next.push_str(&replacement);
        next.push_str(&sql[call.end..]);
        search_from = call.start + replacement.len();
        sql = next;
        changed = true;
    }
    changed.then_some(sql)
}

fn view_function_replacement(args: &[String]) -> Option<String> {
    if args.is_empty() || args.len() > 2 {
        return None;
    }
    let first = args[0].trim();
    if let Some(alias) = qualified_member(first, "oid") {
        return Some(format!("{alias}.relviewdef"));
    }
    // A quoted or bare text name is the `pg_get_viewdef(text)` overload.
    if first.starts_with('\'') && !first.to_ascii_lowercase().contains("::regclass") {
        return None;
    }
    if first.chars().all(|ch| ch.is_alphanumeric() || ch == '_') {
        return None;
    }
    Some(format!(
        "(SELECT max(vcls.relviewdef) FROM pg_catalog.pg_class vcls \
         WHERE vcls.oid = ({first}) AND vcls.relkind = 'v')"
    ))
}

fn qualified_member(expression: &str, member: &str) -> Option<String> {
    let expression = expression.trim();
    let (relation, field) = expression.rsplit_once('.')?;
    let relation = relation.trim();
    if !relation
        .chars()
        .all(|ch| ch.is_alphanumeric() || ch == '_' || ch == '"')
    {
        return None;
    }
    (field.trim().eq_ignore_ascii_case(member)).then(|| relation.to_string())
}

/// psql `\dn+`: the stock `pg_namespace.nspacl` is text, not an array, so
/// `array_to_string(nspacl, ...)` cannot be planned. Keep the same projection
/// and pass the text through. The owner comes from `pg.schemas` rather than
/// the stock hard-coded `pg_get_userbyid`, and the comment is answered by the
/// `pg_description` plan.
fn rewrite_namespace_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("obj_description(n.oid, 'pg_namespace')") {
        return None;
    }
    let mut rewritten = sql.to_string();
    for function in ["pg_catalog.pg_get_userbyid", "pg_get_userbyid"] {
        if let Some(start) = rewritten.to_ascii_lowercase().find(function) {
            let after = start + function.len();
            let Some(close) = rewritten[after..].find(')') else {
                continue;
            };
            let end = after + close + 1;
            rewritten.replace_range(start..end, "lakesoul_schema_owner(n.nspname)");
            break;
        }
    }
    let lower = rewritten.to_ascii_lowercase();
    let start = lower.find("array_to_string(n.nspacl")?;
    let end = rewritten[start..].find(')')? + start;
    rewritten.replace_range(start..=end, "lakesoul_schema_acl(n.nspname)");
    // The namespace query is the first rewrite that matched, so the comment
    // call must be handled here rather than by the later `or_else` fallback.
    Some(rewrite_comment_functions(&rewritten).unwrap_or(rewritten))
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
         lakesoul_policy_roles_text(pol.polroles), \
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

/// Relation planner for the virtual RLS/ACL catalog tables and comments.
///
/// Comments are resolved for every session; ACL columns only exist when
/// `--rbac` supplied a policy session.
#[derive(Debug)]
pub(crate) struct PgCatalogAclPlanner {
    policy: Option<Arc<PolicySession>>,
    comments: Arc<CommentCatalog>,
    views: Arc<ViewCatalog>,
    indexes: Arc<PgIndexCatalog>,
    schemas: Arc<SchemaCatalog>,
}

impl PgCatalogAclPlanner {
    pub(crate) fn new(
        policy: Option<Arc<PolicySession>>,
        comments: Arc<CommentCatalog>,
        views: Arc<ViewCatalog>,
        indexes: Arc<PgIndexCatalog>,
        schemas: Arc<SchemaCatalog>,
    ) -> Self {
        Self {
            policy,
            comments,
            views,
            indexes,
            schemas,
        }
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
                "pg_description" => {
                    let plan = pg_description_plan(&self.comments, &self.schemas)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_views" => {
                    let plan = pg_views_plan(&self.comments, &self.views)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_class" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: "pg_class".into(),
                    };
                    let source = context
                        .context_provider()
                        .get_table_source(table_ref.clone())?;
                    let plan = pg_class_plan(
                        source,
                        table_ref,
                        self.policy.as_ref(),
                        &self.comments,
                        &self.views,
                        &self.indexes,
                    )?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_index" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: "pg_index".into(),
                    };
                    let source = context
                        .context_provider()
                        .get_table_source(table_ref.clone())?;
                    let provider = Arc::new(OverlaidCatalogTable::new(
                        table_provider_of(&source)?,
                        CatalogOverlay::KeyIndexes,
                    ));
                    let table: Arc<dyn TableProvider> =
                        Arc::new(PgIndexTable::new(provider, Arc::clone(&self.indexes)));
                    let plan = virtual_table_plan(table, table_ref)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_constraint" | "pg_am" | "pg_opclass" => {
                    let overlay = match table {
                        "pg_constraint" => CatalogOverlay::KeyConstraints,
                        "pg_am" => CatalogOverlay::AccessMethods,
                        _ => CatalogOverlay::OperatorClasses,
                    };
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: table.into(),
                    };
                    let source = context
                        .context_provider()
                        .get_table_source(table_ref.clone())?;
                    let provider = Arc::new(OverlaidCatalogTable::new(
                        table_provider_of(&source)?,
                        overlay,
                    ));
                    let plan = virtual_table_plan(provider, table_ref)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_indexes" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: "pg_indexes".into(),
                    };
                    let table: Arc<dyn TableProvider> =
                        Arc::new(PgIndexesTable::new(Arc::clone(&self.indexes)));
                    let plan = virtual_table_plan(table, table_ref)?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                "pg_attribute" => {
                    let table_ref = TableReference::Partial {
                        schema: PG_CATALOG.into(),
                        table: "pg_attribute".into(),
                    };
                    let source = context
                        .context_provider()
                        .get_table_source(table_ref.clone())?;
                    let plan = pg_attribute_plan(
                        source,
                        table_ref,
                        self.policy.as_ref(),
                        &self.comments,
                    )?;
                    return Ok(RelationPlanning::Planned(Box::new(
                        PlannedRelation::new(plan, alias.clone()),
                    )));
                }
                _ => {}
            }
            if let Some(policy) = &self.policy {
                match table {
                    "pg_policy" | "pg_policies" => {
                        let table_ref = TableReference::Partial {
                            schema: PG_CATALOG.into(),
                            table: table.into(),
                        };
                        let provider: Arc<dyn TableProvider> = Arc::new(
                            AclPolicyTable::new(Arc::clone(policy), table == "pg_policy"),
                        );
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
                                Arc::new(AclRolesTable::new(Arc::clone(policy)))
                            }
                            _ => Arc::new(AclAuthMembersTable::new(Arc::clone(policy))),
                        };
                        let plan = virtual_table_plan(provider, table_ref)?;
                        return Ok(RelationPlanning::Planned(Box::new(
                            PlannedRelation::new(plan, alias.clone()),
                        )));
                    }
                    _ => {}
                }
            }
        }

        if let (Some(policy), [INFORMATION_SCHEMA, table]) =
            (&self.policy, parts.as_slice())
        {
            let provider: Option<Arc<dyn TableProvider>> = match *table {
                "column_privileges" | "role_column_grants" => {
                    Some(Arc::new(AclColumnPrivilegesTable::new(Arc::clone(policy))))
                }
                "table_privileges" | "role_table_grants" => {
                    Some(Arc::new(AclTablePrivilegesTable::new(Arc::clone(policy))))
                }
                "applicable_roles" => {
                    Some(Arc::new(AclApplicableRolesTable::new(Arc::clone(policy))))
                }
                "enabled_roles" => {
                    Some(Arc::new(AclEnabledRolesTable::new(Arc::clone(policy))))
                }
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

/// The provider behind a `TableSource` returned by the catalog context.
fn table_provider_of(source: &Arc<dyn TableSource>) -> DFResult<Arc<dyn TableProvider>> {
    let source: &dyn std::any::Any = source.as_ref();
    source
        .downcast_ref::<DefaultTableSource>()
        .map(|source| Arc::clone(&source.table_provider))
        .ok_or_else(|| {
            DataFusionError::Plan(
                "catalog relation source is not a table provider".to_string(),
            )
        })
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
fn pg_namespace_source(comments: &Arc<CommentCatalog>) -> DFResult<Arc<dyn TableSource>> {
    pg_catalog_source(comments, "pg_namespace")
}

fn pg_catalog_source(
    comments: &Arc<CommentCatalog>,
    table: &str,
) -> DFResult<Arc<dyn TableSource>> {
    let context = comments.session_context().ok_or_else(|| {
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
    let provider =
        futures::executor::block_on(schema.table(table))?.ok_or_else(|| {
            DataFusionError::Plan(format!("relation \"{table}\" does not exist"))
        })?;
    Ok(Arc::new(DefaultTableSource::new(provider)))
}

/// PostgreSQL's `pg_views`: one row per view in the current database.
///
/// The stock catalog ships an empty static table. The definition and owner
/// come from the connection's view catalog, keyed by the same
/// `(nspname, relname)` pair the `pg_class` join reports.
fn pg_views_plan(
    comments: &Arc<CommentCatalog>,
    views: &Arc<ViewCatalog>,
) -> DFResult<LogicalPlan> {
    let class = pg_scan(comments, "pg_class", "vcls")?;
    let namespace = pg_scan(comments, "pg_namespace", "vnsp")?;
    let joined = LogicalPlanBuilder::from(class)
        .join(
            namespace,
            JoinType::Inner,
            (
                vec![Column::new(
                    Some(TableReference::from("vcls")),
                    "relnamespace",
                )],
                vec![Column::new(Some(TableReference::from("vnsp")), "oid")],
            ),
            None,
        )?
        .filter(pg_column("vcls", "relkind").eq(pg_string("v")))?
        .project(vec![
            pg_column("vnsp", "nspname").alias("schemaname"),
            pg_column("vcls", "relname").alias("viewname"),
            scalar(
                PgViewOwner::new(Arc::clone(views)),
                vec![pg_column("vnsp", "nspname"), pg_column("vcls", "relname")],
            )
            .alias("viewowner"),
            scalar(
                PgViewDefinition::new(Arc::clone(views)),
                vec![pg_column("vnsp", "nspname"), pg_column("vcls", "relname")],
            )
            .alias("definition"),
        ])?
        .build()?;
    LogicalPlanBuilder::from(joined)
        .alias(TableReference::Partial {
            schema: PG_CATALOG.into(),
            table: "pg_views".into(),
        })?
        .build()
}

/// Wrap the stock `pg_class` scan so comments are read from the Arrow
/// schema/table properties, index relations are appended, and, under
/// `--rbac`, the RLS/ACL columns come from the connection's ACL view.
fn pg_class_plan(
    source: Arc<dyn TableSource>,
    table_ref: TableReference,
    policy: Option<&Arc<PolicySession>>,
    comments: &Arc<CommentCatalog>,
    views: &Arc<ViewCatalog>,
    indexes: &Arc<PgIndexCatalog>,
) -> DFResult<LogicalPlan> {
    // Add the synthetic `relkind = 'i'` rows before the comment/ACL
    // projection so every consumer of the planned `pg_class` sees them.
    let class_provider = table_provider_of(&source)?;
    let source: Arc<dyn TableSource> = Arc::new(DefaultTableSource::new(Arc::new(
        PgClassWithIndexes::new(class_provider, Arc::clone(indexes)),
    )));
    let scan = LogicalPlanBuilder::scan(table_ref.clone(), source, None)?.build()?;
    let schema = scan.schema().clone();
    // `pg_class.relnamespace` is the namespace OID. Join the stock
    // `pg_namespace` relation so ACL/RLS/comments are resolved for the exact
    // (schema, relname) pair; a bare relname is ambiguous when public.t and
    // marts.t both exist.
    let namespace_ref = TableReference::Partial {
        schema: PG_CATALOG.into(),
        table: "pg_namespace".into(),
    };
    let namespace_scan = LogicalPlanBuilder::scan(
        namespace_ref.clone(),
        pg_namespace_source(comments)?,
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
        policy.cloned(),
        false,
    )));
    let forced = Arc::new(ScalarUDF::from(PgClassRls::new(
        "lakesoul_pg_relforcerowsecurity",
        policy.cloned(),
        true,
    )));
    let relacl = Arc::new(ScalarUDF::from(PgClassRelacl::new(policy.cloned())));
    let relcomment = Arc::new(ScalarUDF::from(PgClassComment::new(Arc::clone(comments))));
    let relviewdef = Arc::new(ScalarUDF::from(PgViewDefinition::new(Arc::clone(views))));
    let relname = || DfExpr::Column(Column::new(Some(table_ref.clone()), "relname"));
    let nspname = || DfExpr::Column(Column::new(Some(namespace_ref.clone()), "nspname"));
    let mut expressions = Vec::with_capacity(schema.fields().len() + 3);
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
    expressions.push(
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::clone(&relcomment),
            vec![nspname(), relname()],
        ))
        .alias("relcomment"),
    );
    expressions.push(
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::clone(&relviewdef),
            vec![nspname(), relname()],
        ))
        .alias("relviewdef"),
    );
    // LakeSoul keeps storage options as table properties, not `reloptions`.
    let options = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    expressions.push(
        DfExpr::Literal(ScalarValue::try_from(&options)?, None).alias("reloptions"),
    );
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::new(field.as_ref().clone())))
        .collect();
    fields.push((
        qualifier.clone(),
        Arc::new(Field::new("relacl", DataType::Utf8, true)),
    ));
    fields.push((
        qualifier.clone(),
        Arc::new(Field::new("relcomment", DataType::Utf8, true)),
    ));
    fields.push((
        qualifier.clone(),
        Arc::new(Field::new("relviewdef", DataType::Utf8, true)),
    ));
    fields.push((qualifier, Arc::new(Field::new("reloptions", options, true))));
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

/// Append `attacl` and `attcomment` to the stock `pg_attribute` scan.
///
/// The attribute row only carries `attrelid`; join `pg_class` and
/// `pg_namespace` to resolve the (schema, table, column) key used by the ACL
/// view and the comment catalog.
fn pg_attribute_plan(
    source: Arc<dyn TableSource>,
    table_ref: TableReference,
    policy: Option<&Arc<PolicySession>>,
    comments: &Arc<CommentCatalog>,
) -> DFResult<LogicalPlan> {
    let source: Arc<dyn TableSource> = Arc::new(DefaultTableSource::new(Arc::new(
        OverlaidCatalogTable::new(
            table_provider_of(&source)?,
            CatalogOverlay::DeclaredNotNull,
        ),
    )));
    let scan = LogicalPlanBuilder::scan(table_ref.clone(), source, None)?.build()?;
    let schema = scan.schema().clone();
    let class_ref = TableReference::Partial {
        schema: PG_CATALOG.into(),
        table: "pg_class".into(),
    };
    let class_scan = LogicalPlanBuilder::scan(
        class_ref.clone(),
        pg_catalog_source(comments, "pg_class")?,
        None,
    )?
    .build()?;
    let with_class = LogicalPlanBuilder::from(scan)
        .join(
            class_scan,
            JoinType::Inner,
            (
                vec![Column::new(Some(table_ref.clone()), "attrelid")],
                vec![Column::new(Some(class_ref.clone()), "oid")],
            ),
            None,
        )?
        .build()?;
    let namespace_ref = TableReference::Partial {
        schema: PG_CATALOG.into(),
        table: "pg_namespace".into(),
    };
    let namespace_scan = LogicalPlanBuilder::scan(
        namespace_ref.clone(),
        pg_namespace_source(comments)?,
        None,
    )?
    .build()?;
    let joined = LogicalPlanBuilder::from(with_class)
        .join(
            namespace_scan,
            JoinType::Inner,
            (
                vec![Column::new(Some(class_ref.clone()), "relnamespace")],
                vec![Column::new(Some(namespace_ref.clone()), "oid")],
            ),
            None,
        )?
        .build()?;
    let attacl = Arc::new(ScalarUDF::from(PgAttributeAttacl::new(policy.cloned())));
    let attcomment = Arc::new(ScalarUDF::from(PgAttributeComment::new(Arc::clone(
        comments,
    ))));
    let nspname = || DfExpr::Column(Column::new(Some(namespace_ref.clone()), "nspname"));
    let relname = || DfExpr::Column(Column::new(Some(class_ref.clone()), "relname"));
    let attname = || DfExpr::Column(Column::new(Some(table_ref.clone()), "attname"));
    let attacl_expr = || {
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::clone(&attacl),
            vec![nspname(), relname(), attname()],
        ))
        .alias("attacl")
    };
    let attcomment_expr = || {
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::clone(&attcomment),
            vec![nspname(), relname(), attname()],
        ))
        .alias("attcomment")
    };
    let qualifier = schema
        .iter()
        .next()
        .and_then(|(qualifier, _)| qualifier.cloned());
    let mut expressions = Vec::with_capacity(schema.fields().len() + 2);
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = Vec::new();
    let mut has_attacl = false;
    let mut has_attcomment = false;
    for field in schema.fields() {
        match field.name().as_str() {
            "attacl" => {
                // The stock catalog has the column but leaves it empty;
                // replace it in place so the projection has no duplicate
                // field.
                expressions.push(attacl_expr());
                fields.push((
                    qualifier.clone(),
                    Arc::new(Field::new("attacl", DataType::Utf8, true)),
                ));
                has_attacl = true;
            }
            "attcomment" => {
                expressions.push(attcomment_expr());
                fields.push((
                    qualifier.clone(),
                    Arc::new(Field::new("attcomment", DataType::Utf8, true)),
                ));
                has_attcomment = true;
            }
            _ => {
                expressions.push(DfExpr::Column(Column::new(
                    Some(table_ref.clone()),
                    field.name(),
                )));
                fields.push((qualifier.clone(), Arc::new(field.as_ref().clone())));
            }
        }
    }
    if !has_attacl {
        expressions.push(attacl_expr());
        fields.push((
            qualifier.clone(),
            Arc::new(Field::new("attacl", DataType::Utf8, true)),
        ));
    }
    if !has_attcomment {
        expressions.push(attcomment_expr());
        fields.push((
            qualifier,
            Arc::new(Field::new("attcomment", DataType::Utf8, true)),
        ));
    }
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
            table: "pg_attribute".into(),
        })?
        .build()
}

/// Synthesize `pg_description` from the table/column comments.
///
/// The stock table is empty. Rows carry the same synthetic `pg_class` OID a
/// `pg_class` scan reports, so clients can join `objoid = c.oid` and filter
/// `classoid = 'pg_catalog.pg_class'::regclass` exactly as they do on PostgreSQL.
fn pg_description_plan(
    comments: &Arc<CommentCatalog>,
    schemas: &Arc<SchemaCatalog>,
) -> DFResult<LogicalPlan> {
    let classoid = pg_class_oid_plan(comments)?;
    let tables = pg_table_descriptions(comments, classoid.clone())?;
    let columns = pg_column_descriptions(comments, classoid)?;
    let namespaces = pg_schema_descriptions(comments, schemas)?;
    LogicalPlanBuilder::from(tables)
        .union(columns)?
        .union(namespaces)?
        .alias(TableReference::Partial {
            schema: PG_CATALOG.into(),
            table: "pg_description".into(),
        })?
        .build()
}

/// Schema comments in `pg_description`, joined to `pg_namespace` so the
/// `objoid` is the same synthetic OID the namespace scan reports.
fn pg_schema_descriptions(
    comments: &Arc<CommentCatalog>,
    schemas: &Arc<SchemaCatalog>,
) -> DFResult<LogicalPlan> {
    let namespace = pg_scan(comments, "pg_namespace", "n")?;
    let classoid = pg_relation_oid_plan(comments, "pg_namespace")?;
    let joined = LogicalPlanBuilder::from(namespace)
        .cross_join(classoid)?
        .project(vec![
            pg_column("n", "oid").alias("objoid"),
            DfExpr::Column(Column::new(None::<TableReference>, "classoid"))
                .alias("classoid"),
            pg_int(0).alias("objsubid"),
            scalar(
                PgSchemaComment::new(Arc::clone(schemas)),
                vec![pg_column("n", "nspname")],
            )
            .alias("description"),
        ])?
        .filter(
            DfExpr::Column(Column::new(None::<TableReference>, "description"))
                .is_not_null(),
        )?
        .build()?;
    Ok(joined)
}

/// The synthetic `pg_class` OID of one catalog relation.
fn pg_relation_oid_plan(
    comments: &Arc<CommentCatalog>,
    relation: &str,
) -> DFResult<LogicalPlan> {
    let class = pg_scan(comments, "pg_class", "lakesoul_cls")?;
    let namespace = pg_scan(comments, "pg_namespace", "lakesoul_nsp")?;
    let joined = LogicalPlanBuilder::from(class)
        .join(
            namespace,
            JoinType::Inner,
            (
                vec![Column::new(
                    Some(TableReference::from("lakesoul_cls")),
                    "relnamespace",
                )],
                vec![Column::new(
                    Some(TableReference::from("lakesoul_nsp")),
                    "oid",
                )],
            ),
            None,
        )?
        .filter(
            pg_column("lakesoul_nsp", "nspname")
                .eq(pg_string(PG_CATALOG))
                .and(pg_column("lakesoul_cls", "relname").eq(pg_string(relation))),
        )?
        .project(vec![pg_column("lakesoul_cls", "oid").alias("classoid")])?
        .build()?;
    Ok(joined)
}

fn pg_scan(
    comments: &Arc<CommentCatalog>,
    table: &str,
    alias: &str,
) -> DFResult<LogicalPlan> {
    let reference = TableReference::Partial {
        schema: PG_CATALOG.into(),
        table: table.into(),
    };
    LogicalPlanBuilder::scan(reference, pg_catalog_source(comments, table)?, None)?
        .alias(TableReference::from(alias))?
        .build()
}

fn pg_column(alias: &str, column: &str) -> DfExpr {
    DfExpr::Column(Column::new(Some(TableReference::from(alias)), column))
}

fn pg_string(value: &str) -> DfExpr {
    DfExpr::Literal(ScalarValue::Utf8(Some(value.to_string())), None)
}

fn pg_int(value: i32) -> DfExpr {
    DfExpr::Literal(ScalarValue::Int32(Some(value)), None)
}

/// The OID of the `pg_class` catalog relation itself, as assigned by the same
/// stock catalog scan the surrounding query uses.
fn pg_class_oid_plan(comments: &Arc<CommentCatalog>) -> DFResult<LogicalPlan> {
    let class = pg_scan(comments, "pg_class", "lakesoul_cls")?;
    let namespace = pg_scan(comments, "pg_namespace", "lakesoul_nsp")?;
    let joined = LogicalPlanBuilder::from(class)
        .join(
            namespace,
            JoinType::Inner,
            (
                vec![Column::new(
                    Some(TableReference::from("lakesoul_cls")),
                    "relnamespace",
                )],
                vec![Column::new(
                    Some(TableReference::from("lakesoul_nsp")),
                    "oid",
                )],
            ),
            None,
        )?
        .filter(
            pg_column("lakesoul_nsp", "nspname")
                .eq(pg_string(PG_CATALOG))
                .and(pg_column("lakesoul_cls", "relname").eq(pg_string("pg_class"))),
        )?
        .project(vec![pg_column("lakesoul_cls", "oid").alias("classoid")])?
        .build()?;
    Ok(joined)
}

fn pg_table_descriptions(
    comments: &Arc<CommentCatalog>,
    classoid: LogicalPlan,
) -> DFResult<LogicalPlan> {
    let class = pg_scan(comments, "pg_class", "c")?;
    let namespace = pg_scan(comments, "pg_namespace", "n")?;
    let joined = LogicalPlanBuilder::from(class)
        .join(
            namespace,
            JoinType::Inner,
            (
                vec![Column::new(Some(TableReference::from("c")), "relnamespace")],
                vec![Column::new(Some(TableReference::from("n")), "oid")],
            ),
            None,
        )?
        .cross_join(classoid)?
        .project(vec![
            pg_column("c", "oid").alias("objoid"),
            DfExpr::Column(Column::new(None::<TableReference>, "classoid"))
                .alias("classoid"),
            pg_int(0).alias("objsubid"),
            scalar(
                PgClassComment::new(Arc::clone(comments)),
                vec![pg_column("n", "nspname"), pg_column("c", "relname")],
            )
            .alias("description"),
        ])?
        .filter(
            DfExpr::Column(Column::new(None::<TableReference>, "description"))
                .is_not_null(),
        )?
        .build()?;
    Ok(joined)
}

fn pg_column_descriptions(
    comments: &Arc<CommentCatalog>,
    classoid: LogicalPlan,
) -> DFResult<LogicalPlan> {
    let attribute = pg_scan(comments, "pg_attribute", "a")?;
    let class = pg_scan(comments, "pg_class", "c")?;
    let namespace = pg_scan(comments, "pg_namespace", "n")?;
    let with_class = LogicalPlanBuilder::from(attribute)
        .join(
            class,
            JoinType::Inner,
            (
                vec![Column::new(Some(TableReference::from("a")), "attrelid")],
                vec![Column::new(Some(TableReference::from("c")), "oid")],
            ),
            None,
        )?
        .build()?;
    let joined = LogicalPlanBuilder::from(with_class)
        .join(
            namespace,
            JoinType::Inner,
            (
                vec![Column::new(Some(TableReference::from("c")), "relnamespace")],
                vec![Column::new(Some(TableReference::from("n")), "oid")],
            ),
            None,
        )?
        .filter(
            pg_column("a", "attnum")
                .gt(DfExpr::Literal(ScalarValue::Int16(Some(0)), None))
                .and(
                    pg_column("a", "attisdropped")
                        .eq(DfExpr::Literal(ScalarValue::Boolean(Some(false)), None)),
                ),
        )?
        .cross_join(classoid)?
        .project(vec![
            pg_column("c", "oid").alias("objoid"),
            DfExpr::Column(Column::new(None::<TableReference>, "classoid"))
                .alias("classoid"),
            DfExpr::Cast(datafusion::logical_expr::expr::Cast::new(
                Box::new(pg_column("a", "attnum")),
                DataType::Int32,
            ))
            .alias("objsubid"),
            scalar(
                PgAttributeComment::new(Arc::clone(comments)),
                vec![
                    pg_column("n", "nspname"),
                    pg_column("c", "relname"),
                    pg_column("a", "attname"),
                ],
            )
            .alias("description"),
        ])?
        .filter(
            DfExpr::Column(Column::new(None::<TableReference>, "description"))
                .is_not_null(),
        )?
        .build()?;
    Ok(joined)
}

fn scalar<T: ScalarUDFImpl + 'static>(function: T, args: Vec<DfExpr>) -> DfExpr {
    DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(function)),
        args,
    ))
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
            Field::new(
                "polroles",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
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
            Field::new(
                "roles",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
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
            Field::new("with_hierarchy", DataType::Utf8, false),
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
        projection: Option<&[usize]>,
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
        projection: Option<&[usize]>,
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
        projection: Option<&[usize]>,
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
    let directory = policy.roles();
    let mut names = Vec::new();
    let mut relids = Vec::new();
    let mut commands = Vec::new();
    let mut permissive = Vec::new();
    let mut roles = ListBuilder::new(Int32Builder::new());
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
            if row.roles.is_empty() {
                // PostgreSQL stores PUBLIC as OID 0.
                roles.values().append_value(0);
            } else {
                for role in &row.roles {
                    roles
                        .values()
                        .append_value(policy_role_oid(role, &directory));
                }
            }
            roles.append(true);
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
            Arc::new(roles.finish()),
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
    let mut roles = ListBuilder::new(StringBuilder::new());
    let mut commands = Vec::new();
    let mut quals = Vec::new();
    let mut checks = Vec::new();
    for access in visible_access(policy, &view) {
        for row in &access.policies {
            schemas.push(access.schema.clone());
            tables.push(access.table.clone());
            names.push(row.name.clone());
            permissive.push(row.permissive);
            if row.roles.is_empty() {
                roles.values().append_value("PUBLIC");
            } else {
                for role in &row.roles {
                    roles.values().append_value(role.as_str());
                }
            }
            roles.append(true);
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
            Arc::new(roles.finish()),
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
pub(crate) async fn relation_oids(
    state: &dyn Session,
) -> DFResult<HashMap<(String, String), i32>> {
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
    if let Some(catalog) = state.config().get_extension::<PgIndexCatalogExtension>() {
        catalog
            .0
            .record_relations(oids.iter().map(|(relation, oid)| (*oid, relation)));
    }
    Ok(oids)
}

pub(crate) async fn catalog_table(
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
        projection: Option<&[usize]>,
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
        projection: Option<&[usize]>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = table_privileges_batch(&self.policy)?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `information_schema.applicable_roles` for the current user's direct
/// PostgreSQL memberships.
#[derive(Debug)]
struct AclApplicableRolesTable {
    policy: Arc<PolicySession>,
}

impl AclApplicableRolesTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclApplicableRolesTable {
    fn schema(&self) -> SchemaRef {
        applicable_roles_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = applicable_roles_batch(&self.policy)?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

fn applicable_roles_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("grantor", DataType::Utf8, true),
            Field::new("role_name", DataType::Utf8, true),
            Field::new("is_grantable", DataType::Utf8, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

fn applicable_roles_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let directory = policy.roles();
    let user = policy.current_user();
    let mut rows = Vec::new();
    if let Some(member) = directory.role_by_name(&user) {
        for membership in directory
            .memberships()
            .iter()
            .filter(|membership| membership.member_id == member.oid)
        {
            let Some(role) = directory.role(membership.role_id) else {
                continue;
            };
            let grantor = directory
                .role(membership.grantor_id)
                .map(|role| role.name.clone())
                .unwrap_or_else(|| user.clone());
            rows.push((
                grantor,
                role.name.clone(),
                if membership.admin_option { "YES" } else { "NO" },
            ));
        }
    }
    rows.sort_by(|left, right| left.1.cmp(&right.1));
    let mut grantors = Vec::with_capacity(rows.len());
    let mut roles = Vec::with_capacity(rows.len());
    let mut grantable = Vec::with_capacity(rows.len());
    for (grantor, role, is_grantable) in rows {
        grantors.push(grantor);
        roles.push(role);
        grantable.push(is_grantable.to_string());
    }
    RecordBatch::try_new(
        applicable_roles_schema(),
        vec![
            Arc::new(StringArray::from(grantors)),
            Arc::new(StringArray::from(roles)),
            Arc::new(StringArray::from(grantable)),
        ],
    )
    .map_err(Into::into)
}

/// `information_schema.enabled_roles` for the current role and its inherited
/// roles.
#[derive(Debug)]
struct AclEnabledRolesTable {
    policy: Arc<PolicySession>,
}

impl AclEnabledRolesTable {
    fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl TableProvider for AclEnabledRolesTable {
    fn schema(&self) -> SchemaRef {
        enabled_roles_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let batch = enabled_roles_batch(&self.policy)?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

fn enabled_roles_schema() -> SchemaRef {
    static SCHEMA: std::sync::LazyLock<SchemaRef> = std::sync::LazyLock::new(|| {
        Arc::new(Schema::new(vec![Field::new(
            "role_name",
            DataType::Utf8,
            true,
        )]))
    });
    Arc::clone(&SCHEMA)
}

fn enabled_roles_batch(policy: &PolicySession) -> DFResult<RecordBatch> {
    let directory = policy.roles();
    let user = policy.current_user();
    let mut roles = vec![user.clone()];
    roles.extend(directory.effective_role_names(&user));
    roles.sort();
    roles.dedup();
    RecordBatch::try_new(
        enabled_roles_schema(),
        vec![Arc::new(StringArray::from(roles))],
    )
    .map_err(Into::into)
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
    let mut hierarchy = Vec::with_capacity(rows.len());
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
        hierarchy.push("NO".to_string());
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
            Arc::new(StringArray::from(hierarchy)),
        ],
    )
    .map_err(Into::into)
}

/// The PostgreSQL role OID a policy target maps to. PUBLIC is 0, a real
/// PostgreSQL role uses its OID, and a JWT-only user without a role gets a
/// stable synthetic negative OID so `polroles` can still carry the target
/// without pretending it is PUBLIC.
fn policy_role_oid(
    role: &PolicyRole,
    directory: &crate::role_catalog::RoleDirectory,
) -> i32 {
    match role {
        PolicyRole::Public => 0,
        PolicyRole::User { name } | PolicyRole::UserInDomain { name, .. } => directory
            .role_by_name(name)
            .map(|role| role.oid)
            .unwrap_or_else(|| synthetic_policy_role_oid(name)),
    }
}

fn synthetic_policy_role_oid(name: &str) -> i32 {
    // FNV-1a, with the sign bit set so it cannot collide with a real OID.
    let mut hash: u32 = 2_166_136_261;
    for byte in name.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(16_777_619);
    }
    (hash | 0x8000_0000) as i32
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
        assert!(rewritten.contains("lakesoul_policy_roles_text(pol.polroles)"));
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
        assert!(
            rewritten.contains("lakesoul_schema_acl(n.nspname) AS \"Access privileges\"")
        );
        assert!(rewritten.contains("lakesoul_schema_owner(n.nspname) AS \"Owner\""));
        assert!(rewritten.contains("pg_namespace'::regclass"));
        assert!(!rewritten.contains("obj_description(n.oid"));
    }

    #[test]
    fn rewrites_the_psql_column_description_query() {
        let sql = "SELECT a.attname, pg_catalog.col_description(a.attrelid, a.attnum) \
                   AS \"Description\" FROM pg_catalog.pg_attribute a \
                   WHERE a.attnum > 0";
        let rewritten = rewrite(sql).expect("psql column description query");
        assert!(rewritten.contains("a.attcomment AS \"Description\""));
        assert!(!rewritten.contains("col_description"));
    }

    #[test]
    fn rewrites_the_psql_table_description_query() {
        let sql = "SELECT c.relname, obj_description(c.oid, 'pg_class') AS \"Description\" \
                   FROM pg_catalog.pg_class c";
        let rewritten = rewrite(sql).expect("psql table description query");
        assert!(rewritten.contains("c.relcomment AS \"Description\""));
        assert!(!rewritten.contains("obj_description"));
    }

    #[test]
    fn rewrites_direct_comment_functions() {
        let column =
            rewrite("SELECT col_description(1, 2)").expect("direct column lookup");
        assert!(column.contains("FROM pg_catalog.pg_description"));
        assert!(column.contains("objsubid = (2)"));

        let table = rewrite("SELECT obj_description(1, 'pg_class')")
            .expect("direct table lookup");
        assert!(table.contains("FROM pg_catalog.pg_description"));
        assert!(table.contains("objsubid = 0"));

        let regclass =
            rewrite("SELECT obj_description('comment_schema.t'::regclass, 'pg_class')")
                .expect("direct regclass lookup");
        assert!(regclass.contains("objoid = ('comment_schema.t'::regclass)"));

        let namespace = rewrite("SELECT obj_description(1, 'pg_namespace')")
            .expect("direct namespace lookup");
        assert!(namespace.contains("FROM pg_catalog.pg_description"));
        assert!(namespace.contains("pg_namespace'::regclass"));

        let description = rewrite(
            "SELECT description FROM pg_description \
             WHERE classoid = 'pg_class'::regclass",
        )
        .expect("pg_description classoid");
        assert!(description.contains("classoid = 'pg_catalog.pg_class'::regclass"));

        let viewdef = rewrite("SELECT pg_get_viewdef(c.oid) FROM pg_catalog.pg_class c")
            .expect("pg_get_viewdef alias");
        assert!(viewdef.contains("c.relviewdef"));
        assert!(!viewdef.contains("pg_get_viewdef"));

        let direct_viewdef = rewrite("SELECT pg_get_viewdef('public.v'::regclass)")
            .expect("pg_get_viewdef OID");
        assert!(direct_viewdef.contains("max(vcls.relviewdef)"));

        assert!(
            rewrite("SELECT pg_get_viewdef('public.v')").is_none(),
            "the text overload is answered by the UDF"
        );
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
