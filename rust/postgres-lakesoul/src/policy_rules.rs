// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Row-policy and column-privilege enforcement on logical plans.
//!
//! These rules are installed on every pg-wire connection that runs with
//! `--rbac`:
//!
//! * [`RowPolicyRule`] runs before the analyzer's type coercion and puts the
//!   policy predicate above every LakeSoul `TableScan`. The predicate is
//!   evaluated by the normal filter machinery, so joins, CTEs, subqueries and
//!   `EXPLAIN` all see the same rows.
//! * [`ColumnPrivilegeRule`] runs last in the optimizer, after projection
//!   pushdown, and checks the columns a scan actually reads against the
//!   user's column grants.
//!
//! Both rules fail closed: a table that is in a plan but missing from the ACL
//! view is treated as restricted rather than as fully readable.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::{AtomicU8, Ordering};

use datafusion::arrow::array::{Array, BooleanArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::{
    Column, DFSchema, ScalarValue,
    tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
};
use datafusion::datasource::{TableProvider, source_as_provider};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, Filter, LogicalPlan, Projection, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::optimizer::OptimizerRule;
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Delete, Expr as SqlExpr, Insert, Statement, Update, Visit, Visitor,
};
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider;
use lakesoul_metadata::acl::{
    ColumnPrivilegeKind, PolicyCommand, Privilege, RowPolicy, TableAccess,
};
use lakesoul_metadata_proto::entity::TableInfo;
use parking_lot::Mutex;

use crate::acl::AclEntry;
use crate::ddl::{feature_not_supported, normalize_column_ident};
use crate::pg_error::user_error;

/// A row/column access denial raised while planning.
#[derive(Debug)]
pub(crate) enum AclError {
    /// `SET row_security = off` was requested for a table that is subject to
    /// policies.
    RlsDisabled(String),
    /// A new row or a `RETURNING` row violates the table's policies.
    RlsViolation(String),
    /// The query reads a column the user was not granted.
    ColumnDenied { table: String, column: String },
    /// The table is not visible in the connection's catalog.
    TableNotVisible(String),
    /// The table is visible but the caller lacks table-level read access.
    TableDenied(String),
    /// A physical read path cannot apply the table's row policies.
    RlsUnsupported(String),
}

impl AclError {
    pub(crate) fn to_pg_error(&self) -> PgWireError {
        let (message, code) = match self {
            Self::RlsDisabled(table) => (
                format!(
                    "query would be affected by row-level security policy for \
                     table \"{table}\""
                ),
                "42501",
            ),
            Self::RlsViolation(table) => (
                format!(
                    "new row violates row-level security policy for table \"{table}\""
                ),
                "42501",
            ),
            Self::ColumnDenied { table, column } => (
                format!("permission denied for table {table} (column \"{column}\")"),
                "42501",
            ),
            Self::TableNotVisible(table) => {
                (format!("relation \"{table}\" does not exist"), "42P01")
            }
            Self::TableDenied(table) => {
                (format!("permission denied for table {table}"), "42501")
            }
            Self::RlsUnsupported(table) => (
                format!(
                    "row-level security is not supported through this read \
                     path for table \"{table}\"; use a normal SELECT"
                ),
                "0A000",
            ),
        };
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            code.to_string(),
            message,
        )))
    }
}

impl fmt::Display for AclError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RlsDisabled(table) => write!(
                formatter,
                "query would be affected by row-level security policy for table \
                 \"{table}\""
            ),
            Self::RlsViolation(table) => write!(
                formatter,
                "new row violates row-level security policy for table \"{table}\""
            ),
            Self::ColumnDenied { table, column } => {
                write!(
                    formatter,
                    "permission denied for table {table} (column \"{column}\")"
                )
            }
            Self::TableNotVisible(table) => {
                write!(formatter, "relation \"{table}\" does not exist")
            }
            Self::TableDenied(table) => {
                write!(formatter, "permission denied for table {table}")
            }
            Self::RlsUnsupported(table) => write!(
                formatter,
                "row-level security is not supported through this read path \
                 for table \"{table}\"; use a normal SELECT"
            ),
        }
    }
}

impl std::error::Error for AclError {}

/// Which statement a plan belongs to. The DML hooks set this before planning
/// and clear it afterwards; a plain query is always [`PolicyCommand::Select`].
#[derive(Debug, Clone)]
pub(crate) struct PolicyContext {
    pub(crate) command: PolicyCommand,
    pub(crate) target_table_id: Option<String>,
    /// UPDATE/DELETE only: whether the statement reads the target, so SELECT
    /// policies apply in addition to the command policy.
    pub(crate) apply_select_to_target: bool,
    /// UPDATE/DELETE only: skip the column-rule check for the target, whose
    /// columns the hook checks from the AST.
    pub(crate) skip_column_check_target: bool,
    /// Upsert only: the conflict lookup must see every row, including rows
    /// hidden from SELECT. INSERT/UPDATE policies are enforced by explicit
    /// asserts in the upsert plan instead.
    pub(crate) skip_row_policy_target: bool,
}

impl Default for PolicyContext {
    fn default() -> Self {
        Self {
            command: PolicyCommand::Select,
            target_table_id: None,
            apply_select_to_target: false,
            skip_column_check_target: false,
            skip_row_policy_target: false,
        }
    }
}

/// The per-connection policy state shared by the two rules and the DML hooks.
pub(crate) struct PolicySession {
    acl: parking_lot::RwLock<Arc<AclEntry>>,
    roles: parking_lot::RwLock<Arc<crate::role_catalog::RoleDirectory>>,
    /// The token user; `current_user` may be a selected role.
    pub(crate) user: String,
    effective_user: Arc<parking_lot::RwLock<Option<String>>>,
    pub(crate) domains: Vec<String>,
    /// The LakeSoul namespace this connection maps to `public`.
    pub(crate) database: String,
    row_security: AtomicU8,
    context: Mutex<PolicyContext>,
    session_context: Mutex<Weak<SessionContext>>,
    /// Scans this statement has already filtered. DataFusion can optimize the
    /// same plan twice (the fork's execute path and
    /// `execute_logical_plan`), so the rule must not wrap a scan again.
    filtered: Mutex<HashSet<(usize, String)>>,
    /// Columns the applicable policy predicates read, per table. A
    /// column-restricted user needs no SELECT grant on them: PostgreSQL
    /// checks column privileges against the statement's own references, not
    /// against the predicates row security adds.
    policy_columns: Mutex<HashMap<String, HashSet<String>>>,
}

impl fmt::Debug for PolicySession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PolicySession")
            .field("user", &self.user)
            .field("domains", &self.domains)
            .field("row_security", &self.row_security())
            .finish_non_exhaustive()
    }
}

impl PolicySession {
    pub(crate) fn new(
        acl: Arc<AclEntry>,
        roles: Arc<crate::role_catalog::RoleDirectory>,
        user: String,
        effective_user: Arc<parking_lot::RwLock<Option<String>>>,
        domains: Vec<String>,
        database: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            acl: parking_lot::RwLock::new(acl),
            roles: parking_lot::RwLock::new(roles),
            user,
            effective_user,
            domains,
            database,
            // 0 = on, 1 = off; matches the PostgreSQL GUC's default.
            row_security: AtomicU8::new(0),
            context: Mutex::new(PolicyContext::default()),
            session_context: Mutex::new(Weak::new()),
            filtered: Mutex::new(HashSet::new()),
            policy_columns: Mutex::new(HashMap::new()),
        })
    }

    pub(crate) fn view(&self) -> Arc<lakesoul_metadata::acl::AclView> {
        self.acl.read().view()
    }

    pub(crate) fn set_acl(&self, entry: Arc<AclEntry>) {
        *self.acl.write() = entry;
    }

    pub(crate) fn roles(&self) -> Arc<crate::role_catalog::RoleDirectory> {
        Arc::clone(&self.roles.read())
    }

    pub(crate) fn current_user(&self) -> String {
        self.effective_user
            .read()
            .clone()
            .unwrap_or_else(|| self.user.clone())
    }

    pub(crate) fn role_names(&self) -> Vec<String> {
        self.roles().effective_role_names(&self.current_user())
    }

    /// Re-read `pg_roles` / `pg_auth_members` after a role change on this
    /// connection. Catalog virtual tables and `\du` use the new snapshot;
    /// existing plans are not affected because roles do not participate in
    /// table ACL planning yet.
    pub(crate) async fn reload_roles(
        &self,
        client: &lakesoul_metadata::MetaDataClient,
    ) -> lakesoul_metadata::Result<()> {
        let roles = Arc::new(crate::role_catalog::RoleDirectory::load(client).await?);
        *self.roles.write() = roles;
        Ok(())
    }

    /// Start a new statement: clear the target/command context and the scans
    /// filtered for the previous statement.
    pub(crate) fn begin_statement(&self) {
        *self.context.lock() = PolicyContext::default();
        self.filtered.lock().clear();
        self.policy_columns.lock().clear();
    }

    /// Record a column read only by a policy predicate of this statement.
    pub(crate) fn allow_policy_column(&self, table_id: &str, column: &str) {
        self.policy_columns
            .lock()
            .entry(table_id.to_string())
            .or_default()
            .insert(column.to_string());
    }

    pub(crate) fn is_policy_column(&self, table_id: &str, column: &str) -> bool {
        self.policy_columns
            .lock()
            .get(table_id)
            .is_some_and(|columns| columns.contains(column))
    }

    /// Mark a scan as filtered. Returns false when it already was, so a second
    /// optimization pass does not wrap it again.
    fn begin_filtered_scan(&self, source: usize, table: &str) -> bool {
        self.filtered.lock().insert((source, table.to_string()))
    }

    pub(crate) fn set_session_context(&self, context: &Arc<SessionContext>) {
        *self.session_context.lock() = Arc::downgrade(context);
    }

    pub(crate) fn session_context(&self) -> Option<Arc<SessionContext>> {
        self.session_context.lock().upgrade()
    }

    pub(crate) fn statement_context(&self) -> PolicyContext {
        self.context.lock().clone()
    }

    pub(crate) fn set_statement_context(&self, context: PolicyContext) {
        *self.context.lock() = context;
    }

    pub(crate) fn row_security(&self) -> bool {
        self.row_security.load(Ordering::SeqCst) == 0
    }

    pub(crate) fn set_row_security(&self, enabled: bool) {
        self.row_security
            .store(u8::from(!enabled), Ordering::SeqCst);
    }
}

pub(crate) fn policy_session(context: &SessionContext) -> Option<Arc<PolicySession>> {
    context.state().config().get_extension::<PolicySession>()
}

/// A table created by another engine after the last ACL refresh is not in the
/// cached view yet, but the catalog resolves it live. Reconstruct the
/// identity-based part of its access (public, owner, admin, same-domain
/// default) so the planning rules do not fail closed on a table the user can
/// clearly see. Explicit cross-domain grants wait for the next refresh.
fn fallback_access(policy: &PolicySession, info: &TableInfo) -> Option<TableAccess> {
    let same_domain = policy.domains.iter().any(|domain| domain == &info.domain);
    let owner =
        !info.creator.is_empty() && info.creator == policy.current_user() && same_domain;
    let admin = same_domain && policy.view().is_domain_admin(&info.domain);
    let privilege = if matches!(info.domain.as_str(), "public" | "lake-public")
        || (same_domain && (owner || admin))
    {
        Privilege::Write
    } else if same_domain {
        Privilege::Read
    } else {
        Privilege::None
    };
    if privilege == Privilege::None && !owner && !admin {
        return None;
    }
    Some(TableAccess {
        table_id: info.table_id.clone(),
        namespace: info.table_namespace.clone(),
        schema: lakesoul_metadata::pg_schema_of(info).to_string(),
        table: info.table_name.clone(),
        domain: info.domain.clone(),
        creator: info.creator.clone(),
        owner,
        admin,
        privilege,
        select_grant_option: privilege == Privilege::Write,
        write_grant_option: privilege == Privilege::Write,
        internal: lakesoul_metadata::acl::ivm_internal(&info.properties),
        rls_enabled: false,
        rls_forced: false,
        bypass_rls: false,
        policies: Vec::new(),
        columns: Default::default(),
        table_grants: Vec::new(),
        column_grants: Vec::new(),
    })
}

/// The RLS filter rule.
#[derive(Debug)]
pub(crate) struct RowPolicyRule {
    session: Arc<PolicySession>,
}

impl RowPolicyRule {
    pub(crate) fn new(session: Arc<PolicySession>) -> Self {
        Self { session }
    }
}

impl AnalyzerRule for RowPolicyRule {
    fn name(&self) -> &str {
        "lakesoul_row_policy"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> DFResult<LogicalPlan> {
        let Some(context) = self.session.session_context() else {
            return Ok(plan);
        };
        let state = context.state();
        // The statement's own column references, before any policy predicate
        // is added. A policy column that does not appear here is read by the
        // policy alone and must not require a user grant.
        let statement_columns = statement_columns(&plan);
        plan.transform_up(|node| self.rewrite(node, &state, &statement_columns))
            .data()
    }
}

/// Every column name the plan's own expressions reference.
///
/// The plan is the analyzed user statement, so this covers projections,
/// filters, joins, sorts and aggregates. A later pass over an already wrapped
/// plan also sees the policy columns; entries already recorded for the
/// statement are not removed, which keeps the first pass authoritative.
fn statement_columns(plan: &LogicalPlan) -> HashSet<String> {
    let mut columns = HashSet::new();
    let _ = plan.apply(|node| {
        for expression in node.expressions() {
            let _ = expression.apply(|expr| {
                if let DfExpr::Column(column) = expr {
                    columns.insert(column.name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    columns
}

/// The columns a policy predicate reads.
fn predicate_columns(predicate: &DfExpr) -> HashSet<String> {
    let mut columns = HashSet::new();
    let _ = predicate.apply(|expr| {
        if let DfExpr::Column(column) = expr {
            columns.insert(column.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    columns
}

impl RowPolicyRule {
    fn rewrite(
        &self,
        node: LogicalPlan,
        state: &SessionState,
        statement_columns: &HashSet<String>,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let LogicalPlan::TableScan(scan) = node else {
            return Ok(Transformed::no(node));
        };
        let provider = source_as_provider(&scan.source)?;
        let Some(lakesoul) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        };
        let info = lakesoul.table_info();
        let view = self.session.view();
        let Some(access) = view
            .effective_table_access_in_schema(
                &info.table_namespace,
                lakesoul_metadata::pg_schema_of(&info),
                &info.table_name,
            )
            .or_else(|| fallback_access(&self.session, &info))
        else {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        };
        if !access.subject_to_rls() {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        }
        if !self.session.row_security() {
            return Err(DataFusionError::External(Box::new(AclError::RlsDisabled(
                info.table_name.clone(),
            ))));
        }

        let statement = self.session.statement_context();
        let is_target =
            statement.target_table_id.as_deref() == Some(info.table_id.as_str());
        if is_target && statement.skip_row_policy_target {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        }
        let schema = lakesoul.schema();
        // Policies are written against the table's columns, not the query
        // alias. An unqualified schema makes the predicate resolve directly
        // above the scan.
        let mut parse = |sql: &str| parse_policy_expr(state, schema.as_ref(), sql);

        let mut predicates = Vec::new();
        let role_names = self.session.role_names();
        match statement.command {
            PolicyCommand::Insert | PolicyCommand::Select | PolicyCommand::All => {
                predicates.push(policy_predicate(
                    &access,
                    PolicyCommand::Select,
                    false,
                    &self.session.current_user(),
                    &self.session.domains,
                    &role_names,
                    &mut parse,
                )?);
            }
            PolicyCommand::Update | PolicyCommand::Delete => {
                if is_target {
                    if statement.apply_select_to_target {
                        predicates.push(policy_predicate(
                            &access,
                            PolicyCommand::Select,
                            false,
                            &self.session.current_user(),
                            &self.session.domains,
                            &role_names,
                            &mut parse,
                        )?);
                    }
                    predicates.push(policy_predicate(
                        &access,
                        statement.command,
                        false,
                        &self.session.current_user(),
                        &self.session.domains,
                        &role_names,
                        &mut parse,
                    )?);
                } else {
                    predicates.push(policy_predicate(
                        &access,
                        PolicyCommand::Select,
                        false,
                        &self.session.current_user(),
                        &self.session.domains,
                        &role_names,
                        &mut parse,
                    )?);
                }
            }
        }

        let predicate = predicates
            .into_iter()
            .reduce(|left, right| left.and(right))
            .unwrap_or_else(|| lit(true));
        if matches!(
            predicate,
            DfExpr::Literal(ScalarValue::Boolean(Some(true)), _)
        ) {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        }
        // A policy column the statement does not reference is part of the
        // policy's own evaluation, not a read the user must be granted.
        for column in predicate_columns(&predicate) {
            if !statement_columns.contains(&column) {
                self.session.allow_policy_column(&info.table_id, &column);
            }
        }
        let source = Arc::as_ptr(&scan.source) as *const () as usize;
        let table_name = scan.table_name.to_string();
        if !self.session.begin_filtered_scan(source, &table_name) {
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        }
        Ok(Transformed::yes(wrap_scan(scan, predicate)?))
    }
}

/// The column-privilege rule.
#[derive(Debug)]
pub(crate) struct ColumnPrivilegeRule {
    session: Arc<PolicySession>,
}

impl ColumnPrivilegeRule {
    pub(crate) fn new(session: Arc<PolicySession>) -> Self {
        Self { session }
    }
}

impl OptimizerRule for ColumnPrivilegeRule {
    fn name(&self) -> &str {
        "lakesoul_column_privilege"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn datafusion::optimizer::OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let view = self.session.view();
        let statement = self.session.statement_context();
        plan.transform_up(|node| {
            let LogicalPlan::TableScan(scan) = &node else {
                return Ok(Transformed::no(node));
            };
            let provider = source_as_provider(&scan.source)?;
            let Some(lakesoul) = provider.downcast_ref::<LakeSoulTableProvider>() else {
                return Ok(Transformed::no(node));
            };
            let info = lakesoul.table_info();
            if statement.skip_column_check_target
                && statement.target_table_id.as_deref() == Some(info.table_id.as_str())
            {
                return Ok(Transformed::no(node));
            }
            let Some(access) = view
                .effective_table_access_in_schema(
                    &info.table_namespace,
                    lakesoul_metadata::pg_schema_of(&info),
                    &info.table_name,
                )
                .or_else(|| fallback_access(&self.session, &info))
            else {
                return Err(DataFusionError::External(Box::new(
                    AclError::ColumnDenied {
                        table: info.table_name.clone(),
                        column: "*".to_string(),
                    },
                )));
            };
            if access.privilege.can_read() {
                return Ok(Transformed::no(node));
            }
            let source_schema = scan.source.schema();
            let fields: Vec<Arc<datafusion::arrow::datatypes::Field>> =
                match &scan.projection {
                    Some(indices) => indices
                        .iter()
                        .filter_map(|index| source_schema.fields().get(*index).cloned())
                        .collect(),
                    None => source_schema.fields().iter().cloned().collect(),
                };
            if fields.is_empty() {
                if !access.can_select_any() {
                    return Err(DataFusionError::External(Box::new(
                        AclError::ColumnDenied {
                            table: info.table_name.clone(),
                            column: "*".to_string(),
                        },
                    )));
                }
                return Ok(Transformed::no(node));
            }
            for field in fields {
                if self.session.is_policy_column(&info.table_id, field.name()) {
                    // Read only by the statement's row policy.
                    continue;
                }
                if !access.column_allowed(field.name(), ColumnPrivilegeKind::Select) {
                    return Err(DataFusionError::External(Box::new(
                        AclError::ColumnDenied {
                            table: info.table_name.clone(),
                            column: field.name().clone(),
                        },
                    )));
                }
            }
            Ok(Transformed::no(node))
        })
    }
}

/// Parse one stored policy expression against the scan's schema and remove
/// the table qualifiers so the predicate resolves directly above the scan.
fn parse_policy_expr(
    state: &SessionState,
    schema: &datafusion::arrow::datatypes::Schema,
    sql: &str,
) -> DFResult<DfExpr> {
    let df_schema = DFSchema::try_from(schema.clone())?;
    state.create_logical_expr(sql, &df_schema)
}

/// Combine the policies that apply to one command.
///
/// Permissive policies OR together, restrictive policies AND together, and the
/// two groups AND. No permissive policy means the command is denied.
fn policy_predicate(
    access: &TableAccess,
    command: PolicyCommand,
    for_check: bool,
    user: &str,
    domains: &[String],
    role_names: &[String],
    parse: &mut impl FnMut(&str) -> DFResult<DfExpr>,
) -> DFResult<DfExpr> {
    let policies: Vec<&RowPolicy> = access
        .policies
        .iter()
        .filter(|policy| {
            policy.command.covers(command)
                && policy.applies_to(user, domains, &access.domain, role_names)
        })
        .collect();
    let permissive: Vec<&&RowPolicy> =
        policies.iter().filter(|policy| policy.permissive).collect();
    if permissive.is_empty() {
        return Ok(lit(false));
    }

    let mut allowed: Option<DfExpr> = None;
    for policy in permissive {
        let expression = match expression_text(policy, for_check) {
            Some(sql) => parse(sql)?,
            None => lit(true),
        };
        allowed = Some(match allowed {
            Some(current) => current.or(expression),
            None => expression,
        });
    }
    let mut restricted: Option<DfExpr> = None;
    for policy in policies.iter().filter(|policy| !policy.permissive) {
        let expression = match expression_text(policy, for_check) {
            Some(sql) => parse(sql)?,
            None => lit(true),
        };
        restricted = Some(match restricted {
            Some(current) => current.and(expression),
            None => expression,
        });
    }
    Ok(match restricted {
        Some(restricted) => allowed.expect("checked non-empty above").and(restricted),
        None => allowed.expect("checked non-empty above"),
    })
}

/// The expression a policy contributes for row visibility (`USING`) or new-row
/// validation (`WITH CHECK`). PostgreSQL defaults `WITH CHECK` to `USING`, and
/// `USING` to true when omitted.
fn expression_text(policy: &RowPolicy, for_check: bool) -> Option<&str> {
    if for_check {
        match policy.command {
            PolicyCommand::Insert => policy.check_expr.as_deref(),
            PolicyCommand::All | PolicyCommand::Update => policy
                .check_expr
                .as_deref()
                .or(policy.using_expr.as_deref()),
            _ => policy.using_expr.as_deref(),
        }
    } else {
        policy.using_expr.as_deref()
    }
}

/// Put `predicate` above a scan whose projection may not contain the policy
/// columns. The analyzer normally sees `projection: None`, so this is mostly a
/// safety net for plans built by a hook.
fn wrap_scan(
    scan: datafusion::logical_expr::TableScan,
    predicate: DfExpr,
) -> DFResult<LogicalPlan> {
    let original_schema = scan.projected_schema.clone();
    let projection = scan.projection.clone();
    let mut scan = scan;
    // Restore the full scan schema: setting `projection = None` alone leaves
    // `projected_schema` describing the old, narrower projection, and the
    // policy columns would look absent.
    let full_schema = match original_schema
        .iter()
        .next()
        .and_then(|(qualifier, _)| qualifier)
    {
        Some(qualifier) => DFSchema::try_from_qualified_schema(
            qualifier.clone(),
            scan.source.schema().as_ref(),
        )?,
        None => DFSchema::try_from(scan.source.schema().as_ref().clone())?,
    };
    scan.projection = None;
    scan.projected_schema = Arc::new(full_schema);
    // Build the Filter directly: `LogicalPlanBuilder::filter` normalizes an
    // unqualified predicate with the scan's table name, which does not match
    // every provider schema (the LakeSoul provider's schema can be
    // unqualified).
    let filtered = LogicalPlan::Filter(datafusion::logical_expr::Filter::try_new(
        predicate,
        Arc::new(LogicalPlan::TableScan(scan)),
    )?);
    match projection {
        Some(_) if !original_schema.fields().is_empty() => {
            let expressions: Vec<DfExpr> = original_schema
                .fields()
                .iter()
                .map(|field| DfExpr::Column(Column::new_unqualified(field.name())))
                .collect();
            Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
                expressions,
                Arc::new(filtered),
                original_schema,
            )?))
        }
        _ => Ok(filtered),
    }
}

/// Internal UDF that turns a failed `WITH CHECK` into a PostgreSQL `42501`
/// instead of silently dropping the row.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RlsAssert;

impl ScalarUDFImpl for RlsAssert {
    fn name(&self) -> &str {
        "lakesoul_rls_assert"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                Signature::exact(
                    vec![DataType::Boolean, DataType::Utf8],
                    Volatility::Volatile,
                )
            });
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let predicate = args.args[0].clone().into_array(args.number_rows)?;
        let predicate = predicate
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "lakesoul_rls_assert needs a boolean predicate".to_string(),
                )
            })?;
        let table = args.args[1].clone().into_array(args.number_rows)?;
        let table = table
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "lakesoul_rls_assert needs a table name".to_string(),
                )
            })?;
        for index in 0..args.number_rows {
            if predicate.is_null(index) || !predicate.value(index) {
                let name = if table.is_null(index) {
                    "?".to_string()
                } else {
                    table.value(index).to_string()
                };
                return Err(DataFusionError::External(Box::new(AclError::RlsViolation(
                    name,
                ))));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(vec![
            true;
            args.number_rows
        ]))))
    }
}

pub(crate) fn register_assert_udf(context: &SessionContext) {
    context.register_udf(ScalarUDF::from(RlsAssert));
}

fn assert_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(RlsAssert))
}

/// Enforce INSERT column privileges and `WITH CHECK` on the DML input.
///
/// The target table is not scanned, so the analyzer rule cannot see it; this
/// is the write-side counterpart. The guard is a no-op for a table without
/// RLS or column grants.
pub(crate) async fn guard_insert(
    context: &SessionContext,
    database: &str,
    insert: &Insert,
    plan: LogicalPlan,
) -> PgWireResult<LogicalPlan> {
    let Some(policy) = context.state().config().get_extension::<PolicySession>() else {
        return Ok(plan);
    };
    let (table_ref, table_name) =
        crate::insert::target_reference(&insert.table, database)?;
    let Ok(provider) = context.table_provider(table_ref).await else {
        return Ok(plan);
    };
    let any: &dyn std::any::Any = provider.as_ref();
    let Some(lakesoul) = any.downcast_ref::<LakeSoulTableProvider>() else {
        return Ok(plan);
    };
    let info = lakesoul.table_info();
    let view = policy.view();
    let Some(access) = view.effective_table_access_in_schema(
        &info.table_namespace,
        lakesoul_metadata::pg_schema_of(&info),
        &info.table_name,
    ) else {
        return Ok(plan);
    };
    let schema = lakesoul.schema();
    let columns = insert_columns(insert, &schema)?;
    for column in &columns {
        if !access.column_allowed(column, ColumnPrivilegeKind::Insert) {
            return Err(user_error(
                "42501",
                format!("permission denied for table {table_name} (column \"{column}\")"),
            ));
        }
    }
    if !access.subject_to_rls() {
        return Ok(plan);
    }
    if crate::insert::is_do_update(insert) {
        // `DO NOTHING` does not read or update the conflicting row, so
        // PostgreSQL allows it under RLS; `DO UPDATE` is refused earlier, in
        // `prepare_upsert`, before this guard runs.
        return Err(feature_not_supported(format!(
            "INSERT ... ON CONFLICT DO UPDATE is not supported on \
             \"{table_name}\": the table has row-level security"
        )));
    }
    if !policy.row_security() {
        return Err(AclError::RlsDisabled(info.table_name.clone()).to_pg_error());
    }
    let mut parse = |sql: &str| parse_policy_expr(&context.state(), schema.as_ref(), sql);
    let check = policy_predicate(
        &access,
        PolicyCommand::Insert,
        true,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let assert =
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            assert_udf(),
            vec![check, lit(info.table_name.clone())],
        ));
    let LogicalPlan::Dml(mut dml) = plan else {
        return Ok(plan);
    };
    let input = LogicalPlan::Filter(
        Filter::try_new(assert, dml.input.clone())
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?,
    );
    dml.input = Arc::new(input);
    Ok(LogicalPlan::Dml(dml))
}

/// Build the INSERT/UPDATE row-policy predicates for an upsert, or `None`
/// when the effective user is not subject to RLS.
pub(crate) fn upsert_policy(
    context: &SessionContext,
    lakesoul: &LakeSoulTableProvider,
) -> PgWireResult<Option<lakesoul_datafusion::planner::upsert::UpsertPolicy>> {
    let Some(policy) = policy_session(context) else {
        return Ok(None);
    };
    let info = lakesoul.table_info();
    let view = policy.view();
    let Some(access) = view
        .effective_table_access_in_schema(
            &info.table_namespace,
            lakesoul_metadata::pg_schema_of(&info),
            &info.table_name,
        )
        .or_else(|| fallback_access(&policy, &info))
    else {
        return Ok(None);
    };
    if !access.subject_to_rls() {
        return Ok(None);
    }
    if !policy.row_security() {
        return Err(AclError::RlsDisabled(info.table_name.clone()).to_pg_error());
    }
    let schema = lakesoul.schema();
    let mut parse = |sql: &str| parse_policy_expr(&context.state(), schema.as_ref(), sql);
    let insert_check = policy_predicate(
        &access,
        PolicyCommand::Insert,
        true,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let update_using = policy_predicate(
        &access,
        PolicyCommand::Update,
        false,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let update_check = policy_predicate(
        &access,
        PolicyCommand::Update,
        true,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    Ok(Some(lakesoul_datafusion::planner::upsert::UpsertPolicy {
        insert_check,
        update_using,
        update_check,
    }))
}

/// Apply RETURNING column privileges and the SELECT row policy to the plan
/// that produces returned rows.
///
/// The write input and the RETURNING input are separate plans. Filtering the
/// write input would drop rows from the write itself; this wrapper is applied
/// only where the returned rows are evaluated. A row that passes the command
/// policy but not the SELECT policy is written and simply not returned, which
/// is PostgreSQL's `INSERT/UPDATE ... RETURNING` behaviour.
pub(crate) fn guard_returning(
    context: &SessionContext,
    database: &str,
    pg_schema: &str,
    table: &str,
    schema: &Schema,
    spec: &crate::insert::ReturningSpec,
    input: LogicalPlan,
) -> PgWireResult<LogicalPlan> {
    let Some(policy) = policy_session(context) else {
        return Ok(input);
    };
    let view = policy.view();
    let Some(access) = view.effective_table_access_in_schema(database, pg_schema, table)
    else {
        return Ok(input);
    };
    for column in &spec.columns {
        let name = schema
            .fields()
            .get(column.target_index)
            .map(|field| field.name().as_str())
            .unwrap_or("*");
        if !access.column_allowed(name, ColumnPrivilegeKind::Select) {
            return Err(user_error(
                "42501",
                format!("permission denied for table {table} (column \"{name}\")"),
            ));
        }
    }
    if !access.subject_to_rls() {
        return Ok(input);
    }
    if !policy.row_security() {
        return Err(AclError::RlsDisabled(table.to_string()).to_pg_error());
    }
    let mut parse = |sql: &str| parse_policy_expr(&context.state(), schema, sql);
    let predicate = policy_predicate(
        &access,
        PolicyCommand::Select,
        false,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    Ok(LogicalPlan::Filter(
        Filter::try_new(predicate, Arc::new(input))
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?,
    ))
}

/// COPY and INSERT share the write-side guard: column INSERT privileges plus
/// the table's `WITH CHECK` policy.
pub(crate) fn guard_insert_columns(
    context: &SessionContext,
    _database: &str,
    table_name: &str,
    lakesoul: &LakeSoulTableProvider,
    columns: &[String],
    plan: LogicalPlan,
) -> PgWireResult<LogicalPlan> {
    let Some(policy) = policy_session(context) else {
        return Ok(plan);
    };
    let info = lakesoul.table_info();
    let view = policy.view();
    let Some(access) = view
        .effective_table_access_in_schema(
            &info.table_namespace,
            lakesoul_metadata::pg_schema_of(&info),
            &info.table_name,
        )
        .or_else(|| fallback_access(&policy, &info))
    else {
        return Ok(plan);
    };
    for column in columns {
        if !access.column_allowed(column, ColumnPrivilegeKind::Insert) {
            return Err(user_error(
                "42501",
                format!("permission denied for table {table_name} (column \"{column}\")"),
            ));
        }
    }
    if !access.subject_to_rls() {
        return Ok(plan);
    }
    if !policy.row_security() {
        return Err(AclError::RlsDisabled(info.table_name.clone()).to_pg_error());
    }
    let schema = lakesoul.schema();
    let mut parse = |sql: &str| parse_policy_expr(&context.state(), schema.as_ref(), sql);
    let check = policy_predicate(
        &access,
        PolicyCommand::Insert,
        true,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    wrap_dml_assert(plan, check, &info.table_name)
}

/// Columns an INSERT targets: its explicit list, or every column when the
/// statement has no list.
pub(crate) fn insert_columns(
    insert: &Insert,
    schema: &Schema,
) -> PgWireResult<Vec<String>> {
    if insert.columns.is_empty() {
        return Ok(schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect());
    }
    insert
        .columns
        .iter()
        .map(|column| {
            let ident = column
                .0
                .last()
                .and_then(|part| part.as_ident())
                .ok_or_else(|| user_error("42703", "invalid column name in INSERT"))?;
            normalize_column_ident(ident)
        })
        .collect()
}

/// Columns an UPDATE assigns.
pub(crate) fn assigned_columns(update: &Update) -> PgWireResult<Vec<String>> {
    let mut columns = Vec::with_capacity(update.assignments.len());
    for assignment in &update.assignments {
        match &assignment.target {
            AssignmentTarget::ColumnName(name) => {
                let ident = name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .ok_or_else(|| user_error("42703", "invalid assignment target"))?;
                // Do not reject a quoted or unknown name here: the update
                // planner reports PostgreSQL's 42703 for an unknown column.
                // The privilege check only cares about columns the schema has.
                columns.push(if ident.quote_style.is_some() {
                    ident.value.clone()
                } else {
                    ident.value.to_ascii_lowercase()
                });
            }
            _ => {
                return Err(feature_not_supported(
                    "tuple assignment is not supported with column privileges"
                        .to_string(),
                ));
            }
        }
    }
    Ok(columns)
}

#[derive(Default)]
struct ColumnCollector {
    columns: HashSet<String>,
}

impl Visitor for ColumnCollector {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        match expr {
            SqlExpr::Identifier(ident) => {
                self.columns.insert(if ident.quote_style.is_some() {
                    ident.value.clone()
                } else {
                    ident.value.to_ascii_lowercase()
                });
            }
            SqlExpr::CompoundIdentifier(parts) => {
                if let Some(ident) = parts.last() {
                    self.columns.insert(if ident.quote_style.is_some() {
                        ident.value.clone()
                    } else {
                        ident.value.to_ascii_lowercase()
                    });
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn schema_columns(collector: ColumnCollector, schema: &Schema) -> Vec<String> {
    let mut columns: Vec<String> = collector
        .columns
        .into_iter()
        .filter(|column| schema.index_of(column).is_ok())
        .collect();
    columns.sort();
    columns
}

/// Columns an UPDATE reads (WHERE, SET expressions, RETURNING).
pub(crate) fn update_read_columns(update: &Update, schema: &Schema) -> Vec<String> {
    let mut collector = ColumnCollector::default();
    let _ = update.visit(&mut collector);
    schema_columns(collector, schema)
}

/// Columns a DELETE reads (WHERE and RETURNING).
pub(crate) fn delete_read_columns(delete: &Delete, schema: &Schema) -> Vec<String> {
    let mut collector = ColumnCollector::default();
    let _ = delete.visit(&mut collector);
    schema_columns(collector, schema)
}

/// Whether the UPDATE needs SELECT policies on the target (it reads columns).
pub(crate) fn update_reads_target(update: &Update, schema: &Schema) -> bool {
    update.selection.is_some()
        || update.returning.is_some()
        || !update_read_columns(update, schema).is_empty()
}

fn wrap_dml_assert(
    plan: LogicalPlan,
    predicate: DfExpr,
    table: &str,
) -> PgWireResult<LogicalPlan> {
    let assert =
        DfExpr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            assert_udf(),
            vec![predicate, lit(table.to_string())],
        ));
    let LogicalPlan::Dml(mut dml) = plan else {
        return Ok(plan);
    };
    let input = LogicalPlan::Filter(
        Filter::try_new(assert, dml.input.clone())
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?,
    );
    dml.input = Arc::new(input);
    Ok(LogicalPlan::Dml(dml))
}

/// Apply UPDATE `WITH CHECK` to the new-row input. The separate RETURNING
/// input is guarded by [`guard_returning`], not by this write-side filter.
pub(crate) fn guard_update_check(
    context: &SessionContext,
    database: &str,
    pg_schema: &str,
    table: &str,
    schema: &Schema,
    plan: LogicalPlan,
) -> PgWireResult<LogicalPlan> {
    let Some(policy) = policy_session(context) else {
        return Ok(plan);
    };
    let view = policy.view();
    let Some(access) = view.effective_table_access_in_schema(database, pg_schema, table)
    else {
        return Ok(plan);
    };
    if !access.subject_to_rls() {
        return Ok(plan);
    }
    if !policy.row_security() {
        return Err(AclError::RlsDisabled(table.to_string()).to_pg_error());
    }
    let mut parse = |sql: &str| parse_policy_expr(&context.state(), schema, sql);
    let check = policy_predicate(
        &access,
        PolicyCommand::Update,
        true,
        &policy.current_user(),
        &policy.domains,
        &policy.role_names(),
        &mut parse,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    wrap_dml_assert(plan, check, table)
}

/// Used by `CREATE POLICY` validation to reject an `ALTER TABLE` that carries
/// both RLS and a regular action; kept here so the rule and hook share the
/// command vocabulary.
#[allow(dead_code)]
pub(crate) fn is_policy_statement(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::CreatePolicy(_) | Statement::AlterPolicy(_) | Statement::DropPolicy(_)
    )
}
