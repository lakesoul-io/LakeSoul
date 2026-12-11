// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! SQL row-level security and policy DDL.
//!
//! `CREATE POLICY`, `ALTER POLICY`, `DROP POLICY` and the RLS actions of
//! `ALTER TABLE` are PostgreSQL statements that DataFusion cannot plan. This
//! hook validates them against the LakeSoul table schema and stores their
//! definitions in the metadata database; the actual filtering happens in the
//! `lakesoul-datafusion` analyzer rule at query time.
//!
//! Policy expressions are restricted to scalar expressions over the table's
//! columns and a small set of stable functions (`current_user`,
//! `session_user`, `current_setting`, ...). Subqueries, aggregates, window
//! functions, set-returning functions and volatile functions are refused: a
//! policy that can read other tables or change between rows is a security
//! boundary this front end does not audit.

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr as DfExpr, ExprSchemable, Volatility};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    AlterPolicy, AlterPolicyOperation, AlterTable, AlterTableOperation, CreatePolicy,
    CreatePolicyCommand, CreatePolicyType, DropPolicy, Expr, ObjectName, Owner,
    Statement,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::api::results::{Response, Tag};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::response::TransactionStatus;
use lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider;
use lakesoul_metadata::acl::{
    PolicyChange, PolicyCommand, PolicyRole, RowPolicy, TableAccess,
};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClientRef};

use crate::acl::{INSUFFICIENT_PRIVILEGE, UNDEFINED_TABLE, pg_acl};
use crate::ddl::{
    feature_not_supported, normalize_ident, reject_in_transaction, target_table,
};
use crate::pg_error::user_error;
use crate::server::ConnectionSession;
use crate::session_settings::SessionSettingsHook;

const UNDEFINED_OBJECT: &str = "42704";
const DUPLICATE_OBJECT: &str = "42710";
const INVALID_EXPRESSION: &str = "42804";

/// One parsed policy statement.
enum ParsedPolicy<'a> {
    Create(&'a CreatePolicy),
    Alter(&'a AlterPolicy),
    Drop(&'a DropPolicy),
    Rls(&'a AlterTable),
}

impl ParsedPolicy<'_> {
    fn verb(&self) -> &'static str {
        match self {
            Self::Create(_) => "CREATE POLICY",
            Self::Alter(_) => "ALTER POLICY",
            Self::Drop(_) => "DROP POLICY",
            Self::Rls(_) => "ALTER TABLE",
        }
    }
}

/// Hook that owns PostgreSQL policy DDL before the read-only guard sees it.
pub(crate) struct PolicyStatementHook {
    client: MetaDataClientRef,
    database: String,
    user: String,
}

impl PolicyStatementHook {
    pub(crate) fn new(client: MetaDataClientRef, database: String, user: String) -> Self {
        Self {
            client,
            database,
            user,
        }
    }

    async fn execute(
        &self,
        parsed: ParsedPolicy<'_>,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        validate_statement(session_context, client.transaction_status(), parsed.verb())?;
        if self.refresh_acl(client).await?
            && let Some(session) = client.session_extensions().get::<ConnectionSession>()
        {
            session.settings.bump();
        }

        let session_domain = session_context
            .state()
            .config()
            .options()
            .extensions
            .get::<crate::session::PgIdentityConfig>()
            .and_then(|identity| identity.domain.clone())
            .ok_or_else(|| {
                feature_not_supported(
                    "policy DDL requires a domain on the connection".to_string(),
                )
            })?;

        let table = match &parsed {
            ParsedPolicy::Create(policy) => {
                self.create(policy, session_context, &session_domain)
                    .await?
            }
            ParsedPolicy::Alter(policy) => {
                self.alter(policy, session_context, &session_domain).await?
            }
            ParsedPolicy::Drop(policy) => {
                self.drop_policy(policy, session_context, &session_domain)
                    .await?
            }
            ParsedPolicy::Rls(alter) => {
                self.rls(alter, session_context, &session_domain).await?
            }
        };

        // The current connection must see its own policy change immediately;
        // other connections pick it up on their next ACL refresh.
        if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
            match session.session.refresh_acl_now().await {
                Ok(true) => session.settings.bump(),
                Ok(false) => {}
                Err(error) => tracing::warn!(
                    "refreshing table ACLs after {} failed: {error}",
                    parsed.verb()
                ),
            }
        }
        tracing::debug!(
            user = %self.user,
            table = %table,
            statement = parsed.verb(),
            "policy DDL applied"
        );
        Ok(Response::Execution(Tag::new(parsed.verb())))
    }

    async fn refresh_acl(&self, client: &mut dyn HookClient) -> PgWireResult<bool> {
        let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
            return Ok(false);
        };
        session.session.refresh_acl_now().await.map_err(|error| {
            user_error("XX000", format!("refreshing table ACLs failed: {error}"))
        })
    }

    async fn create(
        &self,
        policy: &CreatePolicy,
        context: &SessionContext,
        session_domain: &str,
    ) -> PgWireResult<String> {
        let table = self.table(&policy.table_name, context)?;
        self.manageable(&table, context, session_domain).await?;
        let schema = self.table_schema(&table, context).await?;
        let policy_name = normalize_ident(&policy.name)?;
        let command = policy
            .command
            .map(policy_command)
            .unwrap_or(PolicyCommand::All);
        let permissive =
            !matches!(policy.policy_type, Some(CreatePolicyType::Restrictive));
        validate_policy_shape(
            command,
            policy.using.as_ref(),
            policy.with_check.as_ref(),
        )?;
        let roles = parse_roles(policy.to.as_deref(), &self.user)?;

        let using_expr = policy
            .using
            .as_ref()
            .map(|expr| self.validate_expr(context, &table.to_string(), &schema, expr))
            .transpose()?;
        let check_expr = policy
            .with_check
            .as_ref()
            .map(|expr| self.validate_expr(context, &table.to_string(), &schema, expr))
            .transpose()?;

        self.client
            .apply_policy_changes(&[PolicyChange::CreatePolicy {
                policy: RowPolicy {
                    table_id: self.table_id(&table, context).await?,
                    name: policy_name,
                    permissive,
                    command,
                    roles,
                    using_expr,
                    check_expr,
                },
                created_by: self.user.clone(),
            }])
            .await
            .map_err(policy_error)?;
        Ok(table.to_string())
    }

    async fn alter(
        &self,
        policy: &AlterPolicy,
        context: &SessionContext,
        session_domain: &str,
    ) -> PgWireResult<String> {
        let table = self.table(&policy.table_name, context)?;
        self.manageable(&table, context, session_domain).await?;
        let schema = self.table_schema(&table, context).await?;
        let policy_name = normalize_ident(&policy.name)?;

        let (new_name, roles, using_expr, check_expr) = match &policy.operation {
            AlterPolicyOperation::Rename { new_name } => {
                (Some(normalize_ident(new_name)?), None, None, None)
            }
            AlterPolicyOperation::Apply {
                to,
                using,
                with_check,
            } => {
                let roles = to
                    .as_deref()
                    .map(|to| parse_roles(Some(to), &self.user))
                    .transpose()?;
                let using_expr = using
                    .as_ref()
                    .map(|expr| {
                        self.validate_expr(context, &table.to_string(), &schema, expr)
                    })
                    .transpose()?
                    .map(Some);
                let check_expr = with_check
                    .as_ref()
                    .map(|expr| {
                        self.validate_expr(context, &table.to_string(), &schema, expr)
                    })
                    .transpose()?
                    .map(Some);
                (None, roles, using_expr, check_expr)
            }
        };

        self.client
            .apply_policy_changes(&[PolicyChange::AlterPolicy {
                table_id: self.table_id(&table, context).await?,
                policy_name,
                new_name,
                roles,
                using_expr,
                check_expr,
            }])
            .await
            .map_err(policy_error)?;
        Ok(table.to_string())
    }

    async fn drop_policy(
        &self,
        policy: &DropPolicy,
        context: &SessionContext,
        session_domain: &str,
    ) -> PgWireResult<String> {
        let table = self.table(&policy.table_name, context)?;
        self.manageable(&table, context, session_domain).await?;
        self.client
            .apply_policy_changes(&[PolicyChange::DropPolicy {
                table_id: self.table_id(&table, context).await?,
                policy_name: normalize_ident(&policy.name)?,
                if_exists: policy.if_exists,
            }])
            .await
            .map_err(policy_error)?;
        Ok(table.to_string())
    }

    async fn rls(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        session_domain: &str,
    ) -> PgWireResult<String> {
        if alter
            .operations
            .iter()
            .any(|operation| !is_rls_operation(operation))
        {
            return Err(feature_not_supported(
                "row-level security cannot be combined with other ALTER TABLE \
                 actions in one statement"
                    .to_string(),
            ));
        }
        let Some(table) = self.find_table(&alter.name, context)? else {
            if alter.if_exists {
                return Ok(alter.name.to_string());
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{}\" does not exist", alter.name),
            ));
        };
        let Some(access) = self.table_access(&table, context).await? else {
            if alter.if_exists {
                return Ok(table.to_string());
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        };
        if !access.privilege.can_read() {
            if alter.if_exists {
                return Ok(table.to_string());
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        }
        let table_id = access.table_id.clone();
        self.require_manageable(access, &table.to_string(), session_domain)?;

        let mut enabled = None;
        let mut forced = None;
        for operation in &alter.operations {
            match operation {
                AlterTableOperation::EnableRowLevelSecurity => enabled = Some(true),
                AlterTableOperation::DisableRowLevelSecurity => enabled = Some(false),
                AlterTableOperation::ForceRowLevelSecurity => forced = Some(true),
                AlterTableOperation::NoForceRowLevelSecurity => forced = Some(false),
                _ => unreachable!("non-RLS operation checked above"),
            }
        }
        self.client
            .apply_policy_changes(&[PolicyChange::SetTableRls {
                table_id,
                enabled,
                forced,
                updated_by: self.user.clone(),
            }])
            .await
            .map_err(policy_error)?;
        Ok(table.to_string())
    }

    fn table(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<crate::ddl::PgName> {
        match target_table(context, &self.database, name, crate::ddl::NameUse::Lookup)? {
            crate::ddl::ResolvedName::Found(table) => Ok(table),
            crate::ddl::ResolvedName::Missing => Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
            )),
        }
    }

    fn find_table(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<Option<crate::ddl::PgName>> {
        match target_table(context, &self.database, name, crate::ddl::NameUse::Lookup)? {
            crate::ddl::ResolvedName::Found(table) => Ok(Some(table)),
            crate::ddl::ResolvedName::Missing => Ok(None),
        }
    }

    async fn table_id(
        &self,
        table: &crate::ddl::PgName,
        context: &SessionContext,
    ) -> PgWireResult<String> {
        let schema_provider =
            crate::ddl::schema_for(context, &self.database, &table.schema)?;
        let provider = schema_provider
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                )
            })?;
        let provider: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "policy DDL on \"{table}\" is not supported: it is not a LakeSoul table"
            )));
        };
        Ok(provider.table_info().table_id.clone())
    }

    async fn table_schema(
        &self,
        table: &crate::ddl::PgName,
        context: &SessionContext,
    ) -> PgWireResult<SchemaRef> {
        let schema_provider =
            crate::ddl::schema_for(context, &self.database, &table.schema)?;
        let provider = schema_provider
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                )
            })?;
        let provider: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "policy DDL on \"{table}\" is not supported: it is not a LakeSoul table"
            )));
        };
        Ok(provider.schema())
    }

    async fn table_access(
        &self,
        table: &crate::ddl::PgName,
        context: &SessionContext,
    ) -> PgWireResult<Option<TableAccess>> {
        let Some(acl) = pg_acl(context) else {
            return Ok(None);
        };
        let view = acl.view();
        if let Some(access) = view.effective_table_access_in_schema(
            &self.database,
            &table.schema,
            table.bare(),
        ) {
            return Ok(Some(access));
        }
        acl.entry()
            .live_table_access_in_schema(&self.database, &table.schema, table.bare())
            .await
            .map_err(policy_error)
    }

    async fn manageable(
        &self,
        table: &crate::ddl::PgName,
        context: &SessionContext,
        session_domain: &str,
    ) -> PgWireResult<TableAccess> {
        let Some(access) = self.table_access(table, context).await? else {
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        };
        self.require_manageable(access, &table.to_string(), session_domain)
    }

    fn require_manageable(
        &self,
        access: TableAccess,
        table: &str,
        session_domain: &str,
    ) -> PgWireResult<TableAccess> {
        if !access.is_visible() {
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        }
        if !access.can_ddl() {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("must be owner of table {table}"),
            ));
        }
        if access.domain != session_domain {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!(
                    "permission denied for table {table}: this session acts \
                     only in domain \"{session_domain}\""
                ),
            ));
        }
        if access.is_public() {
            return Err(feature_not_supported(format!(
                "table \"{table}\" is public; row policies are not supported on \
                 open tables"
            )));
        }
        Ok(access)
    }

    fn validate_expr(
        &self,
        context: &SessionContext,
        _table: &str,
        schema: &SchemaRef,
        expr: &Expr,
    ) -> PgWireResult<String> {
        let sql = expr.to_string();
        // Policies address the table's columns directly; an unqualified
        // schema keeps the to-be-stored expression resolvable above a scan
        // regardless of the query alias.
        let df_schema: DFSchema =
            DFSchema::try_from(schema.as_ref().clone()).map_err(|error| {
                user_error(
                    INVALID_EXPRESSION,
                    format!("invalid policy table schema: {error}"),
                )
            })?;
        let planned = context
            .state()
            .create_logical_expr(&sql, &df_schema)
            .map_err(|error| {
                user_error(
                    INVALID_EXPRESSION,
                    format!("invalid policy expression \"{sql}\": {error}"),
                )
            })?;
        let data_type = planned.get_type(&df_schema).map_err(|error| {
            user_error(
                INVALID_EXPRESSION,
                format!("invalid policy expression \"{sql}\": {error}"),
            )
        })?;
        if data_type != DataType::Boolean {
            return Err(user_error(
                INVALID_EXPRESSION,
                format!(
                    "policy expression \"{sql}\" has type {data_type}, expected boolean"
                ),
            ));
        }
        planned
            .apply(|expression| {
                let refused = match expression {
                    DfExpr::AggregateFunction(_) => Some("aggregate functions"),
                    DfExpr::WindowFunction(_) => Some("window functions"),
                    DfExpr::Exists(_)
                    | DfExpr::InSubquery(_)
                    | DfExpr::ScalarSubquery(_)
                    | DfExpr::SetComparison(_) => Some("subqueries"),
                    DfExpr::Unnest(_)
                    | DfExpr::HigherOrderFunction(_)
                    | DfExpr::Lambda(_)
                    | DfExpr::LambdaVariable(_) => {
                        Some("set-returning or lambda expressions")
                    }
                    DfExpr::GroupingSet(_) => Some("grouping sets"),
                    DfExpr::Placeholder(_) => Some("parameters"),
                    DfExpr::OuterReferenceColumn(..) => Some("outer references"),
                    DfExpr::ScalarFunction(function)
                        if function.func.signature().volatility
                            == Volatility::Volatile =>
                    {
                        Some("volatile functions")
                    }
                    _ => None,
                };
                match refused {
                    Some(kind) => Err(DataFusionError::Plan(format!(
                        "policy expression \"{sql}\" uses {kind}, which are not \
                         supported"
                    ))),
                    None => Ok(TreeNodeRecursion::Continue),
                }
            })
            .map_err(|error| {
                user_error(
                    "0A000",
                    format!("policy expression \"{sql}\" is not supported: {error}"),
                )
            })?;
        Ok(sql)
    }
}

fn parse(statement: &Statement) -> Option<ParsedPolicy<'_>> {
    match statement {
        Statement::CreatePolicy(policy) => Some(ParsedPolicy::Create(policy)),
        Statement::AlterPolicy(policy) => Some(ParsedPolicy::Alter(policy)),
        Statement::DropPolicy(policy) => Some(ParsedPolicy::Drop(policy)),
        Statement::AlterTable(alter) if alter.operations.iter().any(is_rls_operation) => {
            Some(ParsedPolicy::Rls(alter))
        }
        _ => None,
    }
}

fn is_rls_operation(operation: &AlterTableOperation) -> bool {
    matches!(
        operation,
        AlterTableOperation::EnableRowLevelSecurity
            | AlterTableOperation::DisableRowLevelSecurity
            | AlterTableOperation::ForceRowLevelSecurity
            | AlterTableOperation::NoForceRowLevelSecurity
    )
}

fn policy_command(command: CreatePolicyCommand) -> PolicyCommand {
    match command {
        CreatePolicyCommand::All => PolicyCommand::All,
        CreatePolicyCommand::Select => PolicyCommand::Select,
        CreatePolicyCommand::Insert => PolicyCommand::Insert,
        CreatePolicyCommand::Update => PolicyCommand::Update,
        CreatePolicyCommand::Delete => PolicyCommand::Delete,
    }
}

fn parse_roles(
    owners: Option<&[Owner]>,
    current_user: &str,
) -> PgWireResult<Vec<PolicyRole>> {
    let Some(owners) = owners else {
        return Ok(Vec::new());
    };
    let mut roles = Vec::with_capacity(owners.len());
    for owner in owners {
        match owner {
            Owner::CurrentRole | Owner::CurrentUser | Owner::SessionUser => {
                roles.push(PolicyRole::User {
                    name: current_user.to_string(),
                });
            }
            Owner::Ident(ident) => {
                let value = if ident.quote_style.is_some() {
                    ident.value.clone()
                } else {
                    ident.value.to_ascii_lowercase()
                };
                if value.is_empty() || value.contains('\0') {
                    return Err(user_error("42601", "invalid policy role name"));
                }
                roles.push(PolicyRole::parse(&value));
            }
        }
    }
    Ok(roles)
}

fn validate_policy_shape(
    command: PolicyCommand,
    using: Option<&Expr>,
    with_check: Option<&Expr>,
) -> PgWireResult<()> {
    if command == PolicyCommand::Insert && using.is_some() {
        return Err(feature_not_supported(
            "INSERT policies take WITH CHECK, not USING".to_string(),
        ));
    }
    if matches!(command, PolicyCommand::Select | PolicyCommand::Delete)
        && with_check.is_some()
    {
        return Err(feature_not_supported(
            "SELECT and DELETE policies take USING, not WITH CHECK".to_string(),
        ));
    }
    Ok(())
}

fn validate_statement(
    session_context: &SessionContext,
    transaction_status: TransactionStatus,
    verb: &str,
) -> PgWireResult<()> {
    if pg_acl(session_context).is_none() {
        return Err(feature_not_supported(
            "row-level security requires --rbac: policies need a client identity"
                .to_string(),
        ));
    }
    reject_in_transaction(transaction_status, verb)
}

fn policy_error(error: LakeSoulMetaDataError) -> PgWireError {
    match error {
        LakeSoulMetaDataError::PermissionDenied(message) => {
            user_error(INSUFFICIENT_PRIVILEGE, message)
        }
        LakeSoulMetaDataError::NotFound(message) => user_error(UNDEFINED_OBJECT, message),
        LakeSoulMetaDataError::AlreadyExists(message) => {
            user_error(DUPLICATE_OBJECT, message)
        }
        other => user_error("XX000", format!("updating row policies failed: {other}")),
    }
}

impl QueryHook for PolicyStatementHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let parsed = parse(statement)?;
            Some(self.execute(parsed, session_context, client).await)
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<
        'a,
        Option<PgWireResult<datafusion::logical_expr::LogicalPlan>>,
    > {
        Box::pin(async move {
            let parsed = parse(statement)?;
            let validated = validate_statement(
                session_context,
                client.transaction_status(),
                parsed.verb(),
            );
            Some(validated.map(|()| SessionSettingsHook::placeholder_plan()))
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a datafusion::logical_expr::LogicalPlan,
        _params: &'a datafusion::common::ParamValues,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let parsed = parse(statement)?;
            Some(self.execute(parsed, session_context, client).await)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rls_operations_are_recognized() {
        assert!(is_rls_operation(
            &AlterTableOperation::EnableRowLevelSecurity
        ));
        assert!(is_rls_operation(
            &AlterTableOperation::DisableRowLevelSecurity
        ));
        assert!(is_rls_operation(
            &AlterTableOperation::ForceRowLevelSecurity
        ));
        assert!(is_rls_operation(
            &AlterTableOperation::NoForceRowLevelSecurity
        ));
    }
}
