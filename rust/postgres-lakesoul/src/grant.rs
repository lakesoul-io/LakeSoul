// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! SQL `GRANT` / `REVOKE` for LakeSoul table ACLs.
//!
//! This is a deliberately small PostgreSQL subset. It maps row privileges
//! onto the three-level ACL model (`none` / `ro` / `rw`):
//!
//! - `SELECT` -> `ro`
//! - `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` or `ALL` -> `rw`
//! - write grants are same-domain only; a cross-domain grant is read-only
//! - `REVOKE` write leaves `ro`; revoking read/all hides a same-domain user
//!   with an explicit `none` row
//! - `TO PUBLIC` becomes the table's domain-wide grant
//!
//! The direct metadata path has its own management API; this hook only serves
//! the pg-wire application layer, using the cluster's metadata connection.

use std::collections::HashSet;

use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    Action, Grant, GrantObjects, Grantee, GranteeName, GranteesType, Ident,
    ObjectNamePart, Privileges, Revoke, Statement,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use lakesoul_metadata::acl::{
    AclChange, AclGranteeKind, AclRevokeScope, ColumnPrivilegeKind, NamespaceAclChange,
    Privilege, SchemaAccess, SchemaAclChange, TableAccess,
};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClientRef};
use pgwire::api::ClientInfo;
use pgwire::api::results::{Response, Tag};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::response::TransactionStatus;

use crate::acl::{INSUFFICIENT_PRIVILEGE, PgAclSession, UNDEFINED_TABLE, pg_acl};
use crate::ddl::{
    PgName, feature_not_supported, name_parts, normalize_column_ident,
    reject_in_transaction, target_table,
};
use crate::pg_error::user_error;
use crate::server::ConnectionSession;
use crate::session_settings::SessionSettingsHook;

/// One table grant decision: the ACL value (`Read` or `Write`) or a revoke
/// scope.
#[derive(Debug, Clone, Copy)]
enum AclAction {
    Grant(Privilege),
    Revoke(AclRevokeScope),
}

/// One column-level action from the same GRANT/REVOKE.
#[derive(Debug, Clone)]
enum ColumnSpec {
    Grant {
        privilege: ColumnPrivilegeKind,
        columns: Vec<String>,
    },
    Revoke {
        /// `None` revokes every command on the column.
        privilege: Option<ColumnPrivilegeKind>,
        columns: Vec<String>,
    },
}

/// Tables a statement applies to.
#[derive(Debug, Clone)]
enum Target {
    Tables(Vec<PgName>),
    /// `ALL TABLES IN SCHEMA ...`, resolved from the namespace's table list
    /// when the statement executes.
    AllTablesInSchema(Vec<String>),
    /// `ON SCHEMA ...`: schema names in the statement's database.
    Schemas(Vec<String>),
    /// `ON DATABASE ...`: database names in the statement.
    Databases(Vec<String>),
}

/// A grantee as written in SQL, before the table's domain is known.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GranteeSpec {
    /// A bare name (`bob`) stays in the table's domain; `domain.name` targets
    /// another domain.
    User {
        domain: Option<String>,
        name: String,
    },
    /// Every user of the table's own domain.
    Public,
}

impl GranteeSpec {
    fn resolve(&self, table_domain: &str) -> (AclGranteeKind, String, String) {
        match self {
            Self::Public => (
                AclGranteeKind::Domain,
                table_domain.to_string(),
                "*".to_string(),
            ),
            Self::User { domain, name } => (
                AclGranteeKind::User,
                domain.clone().unwrap_or_else(|| table_domain.to_string()),
                name.clone(),
            ),
        }
    }
}

/// The validated, still connection-independent form of a GRANT/REVOKE.
#[derive(Debug, Clone)]
struct ParsedAcl {
    grant: bool,
    /// Table-level action, when the statement has one. A column-only GRANT or
    /// REVOKE leaves this `None`.
    table: Option<AclAction>,
    columns: Vec<ColumnSpec>,
    /// `ON SCHEMA` only: USAGE was named.
    schema_usage: bool,
    /// `ON SCHEMA` only: CREATE was named.
    schema_create: bool,
    /// `ON DATABASE` only: the mapped namespace privilege action.
    database: Option<AclAction>,
    target: Target,
    grantees: Vec<GranteeSpec>,
    /// `WITH GRANT OPTION` on a GRANT.
    grant_option: bool,
    /// `REVOKE GRANT OPTION FOR`.
    grant_option_only: bool,
    /// `CASCADE`; the default (`None`/`RESTRICT`) is `false`.
    cascade: bool,
}

impl ParsedAcl {
    fn verb(&self) -> &'static str {
        if self.grant { "GRANT" } else { "REVOKE" }
    }
}

/// A PostgreSQL role-membership GRANT/REVOKE.
#[derive(Debug, Clone)]
struct ParsedRoleGrant {
    grant: bool,
    roles: Vec<String>,
    members: Vec<String>,
}

impl ParsedRoleGrant {
    fn verb(&self) -> &'static str {
        if self.grant {
            "GRANT ROLE"
        } else {
            "REVOKE ROLE"
        }
    }
}

/// PostgreSQL spells a role membership grant as `GRANT role TO member`;
/// sqlparser only understands the explicit `GRANT ROLE role TO member` form.
/// Insert the keyword when the token after GRANT/REVOKE is not a privilege
/// keyword. Privilege statements are left untouched.
pub(crate) fn rewrite_role_grant(sql: &str) -> Option<String> {
    let trimmed = sql.trim_start();
    let leading = &sql[..sql.len() - trimmed.len()];
    let (verb, rest) = if trimmed
        .get(..5)
        .is_some_and(|word| word.eq_ignore_ascii_case("grant"))
        && trimmed
            .get(5..)
            .is_some_and(|rest| rest.starts_with(char::is_whitespace))
    {
        ("GRANT", trimmed.get(5..)?)
    } else if trimmed
        .get(..6)
        .is_some_and(|word| word.eq_ignore_ascii_case("revoke"))
        && trimmed
            .get(6..)
            .is_some_and(|rest| rest.starts_with(char::is_whitespace))
    {
        ("REVOKE", trimmed.get(6..)?)
    } else {
        return None;
    };
    let first = rest
        .split_whitespace()
        .next()?
        .trim_end_matches([';', ','])
        .to_ascii_uppercase();
    if first == "ROLE" || is_privilege_keyword(&first) {
        return None;
    }
    let body = rest.trim_start();
    Some(format!("{leading}{verb} ROLE {body}"))
}

/// Sentinel `GRANTED BY` identifier that carries `REVOKE GRANT OPTION FOR`
/// through sqlparser 0.62, whose `Revoke` AST has no such field.
const GRANT_OPTION_SENTINEL: &str = "__lakesoul_grant_option_for__";

/// Rewrite `REVOKE GRANT OPTION FOR ...` to the plain `REVOKE` form sqlparser
/// understands, marking it with a sentinel `GRANTED BY` clause. PostgreSQL
/// puts `GRANTED BY` before `CASCADE`/`RESTRICT`, so a trailing cascade
/// option is moved after the sentinel.
pub(crate) fn rewrite_revoke_grant_option(sql: &str) -> Option<String> {
    let trimmed = sql.trim_start();
    let leading = &sql[..sql.len() - trimmed.len()];
    let rest = strip_word_ci(trimmed, "REVOKE")?;
    let after_revoke = skip_trivia(rest)?;
    let after_grant = strip_word_ci(after_revoke, "GRANT")?;
    let after_grant = skip_trivia(after_grant)?;
    let after_option = strip_word_ci(after_grant, "OPTION")?;
    let after_option = skip_trivia(after_option)?;
    let body = strip_word_ci(after_option, "FOR")?;
    let body = skip_trivia(body)?;

    let trimmed_end = body.trim_end();
    let (body, semicolon) = match trimmed_end.strip_suffix(';') {
        Some(body) => (body.trim_end(), ";"),
        None => (trimmed_end, ""),
    };
    let (body, cascade) = if let Some((body, word)) = strip_trailing_word(body, "CASCADE")
        .or_else(|| strip_trailing_word(body, "RESTRICT"))
    {
        (body, format!(" {word}"))
    } else {
        (body, String::new())
    };
    Some(format!(
        "{leading}REVOKE {body} GRANTED BY {GRANT_OPTION_SENTINEL}{cascade}{semicolon}"
    ))
}

/// Skip whitespace and SQL comments, returning the text after them.
fn skip_trivia(text: &str) -> Option<&str> {
    let mut rest = text;
    loop {
        let trimmed = rest.trim_start();
        if let Some(after) = trimmed.strip_prefix("--") {
            let end = after.find('\n')?;
            rest = &after[end + 1..];
            continue;
        }
        if let Some(after) = trimmed.strip_prefix("/*") {
            let end = after.find("*/")?;
            rest = &after[end + 2..];
            continue;
        }
        return Some(trimmed);
    }
}

/// Strip a leading SQL word (case-insensitive) and require a word boundary.
fn strip_word_ci<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let prefix = text.get(..word.len())?;
    if !prefix.eq_ignore_ascii_case(word) {
        return None;
    }
    let rest = &text[word.len()..];
    if rest.is_empty() || rest.starts_with(char::is_whitespace) {
        Some(rest)
    } else {
        None
    }
}

/// Strip a trailing SQL word (case-insensitive) and return the word as written.
fn strip_trailing_word<'a>(text: &'a str, word: &str) -> Option<(&'a str, &'a str)> {
    let trimmed = text.trim_end();
    let split = trimmed.len().checked_sub(word.len())?;
    let (head, tail) = trimmed.split_at(split);
    if !tail.eq_ignore_ascii_case(word) {
        return None;
    }
    if !head.is_empty() && !head.ends_with(char::is_whitespace) {
        return None;
    }
    Some((head.trim_end(), tail))
}

fn is_privilege_keyword(word: &str) -> bool {
    matches!(
        word,
        "ALL"
            | "SELECT"
            | "INSERT"
            | "UPDATE"
            | "DELETE"
            | "TRUNCATE"
            | "REFERENCES"
            | "TRIGGER"
            | "CREATE"
            | "CONNECT"
            | "EXECUTE"
            | "TEMPORARY"
            | "TEMP"
            | "USAGE"
            | "SET"
            | "ALTER"
            | "MAINTAIN"
            | "GRANT"
    )
}

/// Hook that owns SQL `GRANT` / `REVOKE` before the read-only guard sees them.
pub(crate) struct AclStatementHook {
    client: MetaDataClientRef,
    namespace: String,
    user: String,
}

impl AclStatementHook {
    pub(crate) fn new(
        client: MetaDataClientRef,
        namespace: String,
        user: String,
    ) -> Self {
        Self {
            client,
            namespace,
            user,
        }
    }

    async fn execute(
        &self,
        parsed: ParsedAcl,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        validate_statement(session_context, client.transaction_status(), parsed.verb())?;
        // A table created by another engine since the last refresh may not be
        // in the connection's ACL view yet. A grant/revoke is rare enough to
        // refresh once before resolving targets.
        if let Some(session) = client.session_extensions().get::<ConnectionSession>()
            && session
                .session
                .refresh_acl_now()
                .await
                .map_err(acl_refresh_error)?
        {
            session.settings.bump();
        }

        let acl = pg_acl(session_context).expect("validated --rbac");
        // GRANT is a session operation: the caller is identified by the token's
        // group, not by the cluster's write domain.
        let session_domain = session_context
            .state()
            .config()
            .options()
            .extensions
            .get::<crate::session::PgIdentityConfig>()
            .and_then(|identity| identity.domain.clone())
            .ok_or_else(|| {
                feature_not_supported(
                    "GRANT requires a domain on the connection".to_string(),
                )
            })?;
        if matches!(parsed.target, Target::Schemas(_)) {
            return self
                .execute_schemas(parsed, session_context, client, &acl, &session_domain)
                .await;
        }
        if matches!(parsed.target, Target::Databases(_)) {
            return self
                .execute_databases(parsed, session_context, client, &acl, &session_domain)
                .await;
        }
        if let Target::AllTablesInSchema(schemas) = &parsed.target {
            for schema in schemas {
                crate::ddl::schema_for(session_context, &self.namespace, schema)?;
            }
        }
        let tables = match &parsed.target {
            Target::Tables(names) => self.resolve_named(&acl, names).await?,
            Target::AllTablesInSchema(schemas) => self.resolve_all(&acl, schemas).await?,
            // Handled by the early returns above.
            Target::Schemas(_) => unreachable!("schema grants use execute_schemas"),
            Target::Databases(_) => unreachable!("database grants use execute_databases"),
        };
        // A delegated grantor acts as the effective user after SET ROLE. The
        // owner/space-admin bypass still requires the token to act in the
        // table's own domain.
        let actor = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.current_user())
            .unwrap_or_else(|| self.user.clone());
        for table in &tables {
            require_grantable(table, &parsed, &session_domain, &actor)?;
        }
        let roles = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.roles())
            .unwrap_or_default();
        let changes =
            build_changes(&parsed, &tables, &actor, &session_domain, roles.as_ref())?;
        self.client
            .apply_acl_changes(&changes)
            .await
            .map_err(acl_write_error)?;

        // The current connection sees its own grant at once. Other sessions,
        // and the S3 proxy, pick it up within their five-second ACL TTL. The
        // grants are already committed; a failed refresh must not turn a
        // successful GRANT/REVOKE into a client error.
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

        Ok(Response::Execution(Tag::new(parsed.verb())))
    }

    /// `GRANT`/`REVOKE ... ON SCHEMA ...`: schema USAGE/CREATE privileges.
    async fn execute_schemas(
        &self,
        parsed: ParsedAcl,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
        acl: &PgAclSession,
        session_domain: &str,
    ) -> PgWireResult<Response> {
        let Target::Schemas(schemas) = &parsed.target else {
            unreachable!("execute_schemas target");
        };
        let mut accesses = Vec::with_capacity(schemas.len());
        for schema in schemas {
            if schema.eq_ignore_ascii_case(lakesoul_metadata::PUBLIC_PG_SCHEMA) {
                return Err(feature_not_supported(
                    "GRANT/REVOKE ON SCHEMA public is not supported: public \
                     follows the namespace privilege"
                        .to_string(),
                ));
            }
            crate::ddl::schema_for(session_context, &self.namespace, schema)?;
            let Some(access) = acl.view().schema_access(&self.namespace, schema) else {
                return Err(user_error(
                    INSUFFICIENT_PRIVILEGE,
                    format!("permission denied for schema {schema}"),
                ));
            };
            accesses.push(access);
        }
        // A delegated grantor acts as the effective user after SET ROLE.
        let actor = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.current_user())
            .unwrap_or_else(|| self.user.clone());
        for access in &accesses {
            require_schema_grantable(access, &parsed, session_domain)?;
        }
        let roles = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.roles())
            .unwrap_or_default();
        let changes = build_schema_changes(
            &parsed,
            &accesses,
            &actor,
            session_domain,
            roles.as_ref(),
        )?;
        self.client
            .apply_schema_acl_changes(&changes)
            .await
            .map_err(|error| match error {
                LakeSoulMetaDataError::PermissionDenied(message) => {
                    user_error(INSUFFICIENT_PRIVILEGE, message)
                }
                LakeSoulMetaDataError::NotFound(message) => user_error("3F000", message),
                LakeSoulMetaDataError::DependentObjects(message) => {
                    user_error("2BP01", message)
                }
                other => {
                    user_error("XX000", format!("updating schema ACLs failed: {other}"))
                }
            })?;

        if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
            match session.session.refresh_acl_now().await {
                Ok(true) => session.settings.bump(),
                Ok(false) => {}
                Err(error) => tracing::warn!(
                    "refreshing schema ACLs after {} failed: {error}",
                    parsed.verb()
                ),
            }
        }
        Ok(Response::Execution(Tag::new(parsed.verb())))
    }

    /// `GRANT`/`REVOKE ... ON DATABASE ...`: the database ACL is the
    /// namespace ACL (`CREATE`/`ALL` -> `rw`, `CONNECT`/`TEMP` -> `ro`).
    async fn execute_databases(
        &self,
        parsed: ParsedAcl,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
        acl: &PgAclSession,
        session_domain: &str,
    ) -> PgWireResult<Response> {
        let Target::Databases(names) = &parsed.target else {
            unreachable!("execute_databases target");
        };
        for name in names {
            if name != &self.namespace {
                return Err(feature_not_supported(
                    "cross-database GRANT/REVOKE is not supported: a connection \
                     addresses exactly one database"
                        .to_string(),
                ));
            }
        }
        let view = acl.view();
        let Some(access) = view.namespace_access(&self.namespace) else {
            return Err(user_error(
                "3D000",
                format!("database \"{}\" does not exist", self.namespace),
            ));
        };
        let database_domain = access.domain.clone();
        if matches!(database_domain.as_str(), "public" | "lake-public") {
            return Err(feature_not_supported(format!(
                "database \"{}\" is open and takes no ACL",
                self.namespace
            )));
        }
        if !((access.owner || access.admin) && database_domain == session_domain) {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied for database {}", self.namespace),
            ));
        }
        if parsed.grant_option {
            return Err(feature_not_supported(
                "WITH GRANT OPTION is not supported for database grants".to_string(),
            ));
        }
        if parsed.grant_option_only {
            return Err(feature_not_supported(
                "REVOKE GRANT OPTION FOR is not supported for database grants"
                    .to_string(),
            ));
        }
        let Some(action) = parsed.database else {
            return Err(feature_not_supported(
                "GRANT/REVOKE ON DATABASE requires CONNECT, TEMPORARY, CREATE or ALL"
                    .to_string(),
            ));
        };
        let actor = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.current_user())
            .unwrap_or_else(|| self.user.clone());
        let roles = crate::policy_rules::policy_session(session_context)
            .map(|policy| policy.roles())
            .unwrap_or_default();
        let changes = build_namespace_changes(
            &parsed.grantees,
            action,
            &access,
            &actor,
            roles.as_ref(),
        )?;
        self.client
            .apply_namespace_acl_changes(&changes)
            .await
            .map_err(|error| match error {
                LakeSoulMetaDataError::PermissionDenied(message) => {
                    user_error(INSUFFICIENT_PRIVILEGE, message)
                }
                LakeSoulMetaDataError::NotFound(message) => user_error("3D000", message),
                other => {
                    user_error("XX000", format!("updating database ACLs failed: {other}"))
                }
            })?;
        if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
            match session.session.refresh_acl_now().await {
                Ok(true) => session.settings.bump(),
                Ok(false) => {}
                Err(error) => tracing::warn!(
                    "refreshing database ACLs after {} failed: {error}",
                    parsed.verb()
                ),
            }
        }
        Ok(Response::Execution(Tag::new(parsed.verb())))
    }

    async fn resolve_named(
        &self,
        acl: &PgAclSession,
        names: &[PgName],
    ) -> PgWireResult<Vec<TableAccess>> {
        let mut tables = Vec::with_capacity(names.len());
        for name in names {
            let access = self.table_access(acl, name).await?;
            tables.push(require_visible(access, &name.to_string())?);
        }
        Ok(tables)
    }

    /// Resolve `ALL TABLES IN SCHEMA ...` from the namespace's table list, not
    /// from the grantor's view: a domain administrator must be able to grant
    /// on every table in the selected schemas, and a table they cannot see
    /// must fail the statement rather than be silently skipped.
    async fn resolve_all(
        &self,
        acl: &PgAclSession,
        schemas: &[String],
    ) -> PgWireResult<Vec<TableAccess>> {
        let mut tables = Vec::new();
        for schema in schemas {
            if *schema == lakesoul_metadata::PUBLIC_PG_SCHEMA {
                let table_names = self
                    .client
                    .get_all_table_name_id_by_namespace(&self.namespace)
                    .await
                    .map_err(acl_write_error)?;
                for table in table_names {
                    if is_open_domain(&table.domain) {
                        // public/lake-public tables take no ACL; they are
                        // already open.
                        continue;
                    }
                    let name = PgName::new(schema.clone(), table.table_name.clone());
                    let access = self.table_access(acl, &name).await?;
                    if access.as_ref().is_some_and(|access| access.is_public()) {
                        // A legacy table_name_id row can carry an empty/old
                        // domain while table_info already says public. The
                        // resolved access is the authoritative answer.
                        continue;
                    }
                    tables.push(require_visible(access, &name.to_string())?);
                }
            } else {
                let infos = self
                    .client
                    .list_table_infos_by_schema(&self.namespace, schema)
                    .await
                    .map_err(acl_write_error)?;
                for info in infos {
                    if info.table_name.is_empty()
                        || is_open_domain(&info.domain)
                        || lakesoul_metadata::acl::ivm_internal(&info.properties)
                    {
                        continue;
                    }
                    let name = PgName::new(schema.clone(), info.table_name);
                    let access = self.table_access(acl, &name).await?;
                    if access.as_ref().is_some_and(|access| access.is_public()) {
                        continue;
                    }
                    tables.push(require_visible(access, &name.to_string())?);
                }
            }
        }
        Ok(tables)
    }

    /// The table's effective access, falling back to a live lookup for a table
    /// another engine created after the last ACL view refresh.
    async fn execute_role(
        &self,
        parsed: ParsedRoleGrant,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        validate_statement(session_context, client.transaction_status(), parsed.verb())?;
        let acl = pg_acl(session_context).expect("validated --rbac");
        let domain = session_context
            .state()
            .config()
            .options()
            .extensions
            .get::<crate::session::PgIdentityConfig>()
            .and_then(|identity| identity.domain.clone())
            .ok_or_else(|| {
                feature_not_supported(
                    "role grants require a domain on the connection".to_string(),
                )
            })?;
        let policy =
            crate::policy_rules::policy_session(session_context).ok_or_else(|| {
                feature_not_supported("role grants require --rbac".to_string())
            })?;
        // A peer connection may have created the role or changed membership
        // since this session loaded its snapshot. A role grant is rare, so
        // re-read the directory before deciding.
        policy
            .reload_roles(self.client.as_ref())
            .await
            .map_err(|error| {
                user_error("XX000", format!("reading role membership: {error}"))
            })?;
        let roles = policy.roles();
        let domain_admin = acl.view().is_domain_admin(&domain);

        for role_name in &parsed.roles {
            let role = roles.role_by_name(role_name).ok_or_else(|| {
                user_error("42704", format!("role \"{role_name}\" does not exist"))
            })?;
            for member_name in &parsed.members {
                let member = roles.role_by_name(member_name).ok_or_else(|| {
                    user_error("42704", format!("role \"{member_name}\" does not exist"))
                })?;
                // A member may always leave a role; every other change needs
                // superuser, ADMIN OPTION, or a domain-admin grant of a
                // domain role.
                let leaving = !parsed.grant && member_name == &self.user;
                if !leaving
                    && !self
                        .role_grant_allowed(
                            roles.as_ref(),
                            &domain,
                            domain_admin,
                            role,
                            member,
                        )
                        .await?
                {
                    return Err(user_error(
                        INSUFFICIENT_PRIVILEGE,
                        format!(
                            "permission denied to {} role \"{role_name}\"",
                            if parsed.grant { "grant" } else { "revoke" }
                        ),
                    ));
                }
                let result = if parsed.grant {
                    self.client
                        .grant_pg_role(&role.name, &member.name, false)
                        .await
                } else {
                    self.client.revoke_pg_role(&role.name, &member.name).await
                };
                result.map_err(role_grant_error)?;
            }
        }
        // The connection's `pg_roles` / `pg_auth_members` snapshot should
        // reflect the change before the next statement.
        policy
            .reload_roles(self.client.as_ref())
            .await
            .map_err(|error| {
                user_error("XX000", format!("refreshing role membership: {error}"))
            })?;
        Ok(Response::Execution(Tag::new(parsed.verb())))
    }

    async fn role_grant_allowed(
        &self,
        roles: &crate::role_catalog::RoleDirectory,
        domain: &str,
        domain_admin: bool,
        role: &lakesoul_metadata::acl::PgRoleInfo,
        member: &lakesoul_metadata::acl::PgRoleInfo,
    ) -> PgWireResult<bool> {
        let grantor = roles.role_by_name(&self.user);
        if grantor.is_some_and(|role| role.superuser) {
            return Ok(true);
        }
        // Do not let a non-superuser hand out a superuser role even through
        // an admin grant on that role.
        if role.superuser {
            return Ok(false);
        }
        if let Some(grantor) = grantor
            && roles.memberships().iter().any(|membership| {
                membership.role_id == role.oid
                    && membership.member_id == grantor.oid
                    && membership.admin_option
            })
        {
            return Ok(true);
        }
        // Domain administrators manage their own two membership roles. They
        // cannot promote a user into `<domain>_admins`; that remains a
        // superuser operation.
        if domain_admin && (role.name == domain || role.name == format!("{domain}_users"))
        {
            return self
                .client
                .is_domain_user(domain, &member.name)
                .await
                .map_err(|error| {
                    user_error("XX000", format!("reading domain users: {error}"))
                });
        }
        Ok(false)
    }

    async fn table_access(
        &self,
        acl: &PgAclSession,
        name: &PgName,
    ) -> PgWireResult<Option<TableAccess>> {
        let view = acl.view();
        if let Some(access) = view.effective_table_access_in_schema(
            &self.namespace,
            &name.schema,
            name.bare(),
        ) && access.is_visible()
        {
            return Ok(Some(access));
        }
        let Some(mut live) = acl
            .entry()
            .live_table_access_in_schema(&self.namespace, &name.schema, name.bare())
            .await
            .map_err(acl_write_error)?
        else {
            return Ok(None);
        };
        let namespace_privilege = view.namespace_privilege(&self.namespace);
        live.privilege = namespace_privilege.min(live.privilege);
        if !namespace_privilege.can_write() {
            live.write_grant_option = false;
            live.columns.retain_select();
        }
        if !namespace_privilege.can_read() {
            live.select_grant_option = false;
        }
        Ok(Some(live))
    }
}

impl QueryHook for AclStatementHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let role = match parse_role_grant(statement) {
                Ok(Some(parsed)) => Some(parsed),
                Ok(None) => None,
                Err(error) => return Some(Err(error)),
            };
            if let Some(parsed) = role {
                return Some(self.execute_role(parsed, session_context, client).await);
            }
            let parsed = match parse_acl(statement, &self.namespace, session_context)? {
                Ok(parsed) => parsed,
                Err(error) => return Some(Err(error)),
            };
            Some(self.execute(parsed, session_context, client).await)
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            // Only syntax and session-level checks run at Parse. Table lookup and
            // authorization happen at Execute, like a normal PostgreSQL statement.
            let role = match parse_role_grant(statement) {
                Ok(Some(parsed)) => Some(parsed),
                Ok(None) => None,
                Err(error) => return Some(Err(error)),
            };
            if let Some(parsed) = role {
                let validated = validate_statement(
                    session_context,
                    client.transaction_status(),
                    parsed.verb(),
                );
                return Some(validated.map(|()| SessionSettingsHook::placeholder_plan()));
            }
            let parsed = match parse_acl(statement, &self.namespace, session_context)? {
                Ok(parsed) => parsed,
                Err(error) => return Some(Err(error)),
            };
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
        _logical_plan: &'a LogicalPlan,
        _params: &'a datafusion::common::ParamValues,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let role = match parse_role_grant(statement) {
                Ok(Some(parsed)) => Some(parsed),
                Ok(None) => None,
                Err(error) => return Some(Err(error)),
            };
            if let Some(parsed) = role {
                return Some(self.execute_role(parsed, session_context, client).await);
            }
            let parsed = match parse_acl(statement, &self.namespace, session_context)? {
                Ok(parsed) => parsed,
                Err(error) => return Some(Err(error)),
            };
            Some(self.execute(parsed, session_context, client).await)
        })
    }
}

fn validate_statement(
    session_context: &SessionContext,
    transaction_status: TransactionStatus,
    verb: &str,
) -> PgWireResult<()> {
    if pg_acl(session_context).is_none() {
        return Err(feature_not_supported(
            "GRANT/REVOKE requires --rbac: table ACLs need a client identity".to_string(),
        ));
    }
    reject_in_transaction(transaction_status, verb)
}

fn parse_acl(
    statement: &Statement,
    database: &str,
    context: &SessionContext,
) -> Option<PgWireResult<ParsedAcl>> {
    match statement {
        Statement::Grant(grant) => Some(parse_grant(grant, database, context)),
        Statement::Revoke(revoke) => Some(parse_revoke(revoke, database, context)),
        _ => None,
    }
}

/// Role membership is a separate statement shape: `GRANT role TO member` has
/// no `ON` object and carries an `Action::Role`. Returning `None` leaves
/// ordinary table ACL statements to [`parse_acl`].
fn parse_role_grant(statement: &Statement) -> PgWireResult<Option<ParsedRoleGrant>> {
    match statement {
        Statement::Grant(grant) => {
            let Some(roles) = role_actions(&grant.privileges)? else {
                return Ok(None);
            };
            if grant.objects.is_some() {
                return Err(feature_not_supported(
                    "GRANT ROLE does not take an ON object".to_string(),
                ));
            }
            if grant.with_grant_option {
                return Err(feature_not_supported(
                    "GRANT ROLE ... WITH ADMIN OPTION is not supported yet".to_string(),
                ));
            }
            if grant.as_grantor.is_some()
                || grant.granted_by.is_some()
                || grant.current_grants.is_some()
            {
                return Err(feature_not_supported(
                    "AS GRANTOR, GRANTED BY and CURRENT GRANTS are not \
                     supported for role grants"
                        .to_string(),
                ));
            }
            Ok(Some(ParsedRoleGrant {
                grant: true,
                roles,
                members: role_members(&grant.grantees)?,
            }))
        }
        Statement::Revoke(revoke) => {
            let Some(roles) = role_actions(&revoke.privileges)? else {
                return Ok(None);
            };
            if revoke.objects.is_some() {
                return Err(feature_not_supported(
                    "REVOKE ROLE does not take an ON object".to_string(),
                ));
            }
            if revoke.granted_by.is_some() {
                return Err(feature_not_supported(
                    "GRANTED BY is not supported for role grants".to_string(),
                ));
            }
            Ok(Some(ParsedRoleGrant {
                grant: false,
                roles,
                members: role_members(&revoke.grantees)?,
            }))
        }
        _ => Ok(None),
    }
}

fn role_actions(privileges: &Privileges) -> PgWireResult<Option<Vec<String>>> {
    let Privileges::Actions(actions) = privileges else {
        return Ok(None);
    };
    let mut roles = Vec::new();
    for action in actions {
        let Action::Role { role } = action else {
            // A mixed statement keeps the table-ACL parser in charge.
            return Ok(None);
        };
        let parts = name_parts(role)?;
        let [role] = parts.as_slice() else {
            return Err(feature_not_supported(
                "a role name must be unqualified".to_string(),
            ));
        };
        roles.push(role.clone());
    }
    Ok((!roles.is_empty()).then_some(roles))
}

fn role_members(
    grantees: &[datafusion::sql::sqlparser::ast::Grantee],
) -> PgWireResult<Vec<String>> {
    let mut members = Vec::with_capacity(grantees.len());
    for grantee in parse_grantees(grantees)? {
        match grantee {
            GranteeSpec::User { domain: None, name } => members.push(name),
            GranteeSpec::User {
                domain: Some(_), ..
            } => {
                return Err(feature_not_supported(
                    "a role member must be an unqualified role name".to_string(),
                ));
            }
            GranteeSpec::Public => {
                return Err(feature_not_supported(
                    "PUBLIC cannot be a role member".to_string(),
                ));
            }
        }
    }
    Ok(members)
}

fn parse_grant(
    grant: &Grant,
    database: &str,
    context: &SessionContext,
) -> PgWireResult<ParsedAcl> {
    if grant.as_grantor.is_some()
        || grant.granted_by.is_some()
        || grant.current_grants.is_some()
    {
        return Err(feature_not_supported(
            "AS GRANTOR, GRANTED BY and CURRENT GRANTS are not supported".to_string(),
        ));
    }
    if matches!(grant.objects.as_ref(), Some(GrantObjects::Databases(_))) {
        let database_action = database_privileges(&grant.privileges, true)?;
        return Ok(ParsedAcl {
            grant: true,
            table: None,
            columns: Vec::new(),
            schema_usage: false,
            schema_create: false,
            database: Some(database_action),
            target: parse_targets(grant.objects.as_ref(), database, context)?,
            grantees: parse_grantees(&grant.grantees)?,
            grant_option: grant.with_grant_option,
            grant_option_only: false,
            cascade: false,
        });
    }
    if matches!(grant.objects.as_ref(), Some(GrantObjects::Schemas(_))) {
        let (schema_usage, schema_create) =
            schema_privileges(&grant.privileges, "GRANT")?;
        return Ok(ParsedAcl {
            grant: true,
            table: None,
            columns: Vec::new(),
            schema_usage,
            schema_create,
            database: None,
            target: parse_targets(grant.objects.as_ref(), database, context)?,
            grantees: parse_grantees(&grant.grantees)?,
            grant_option: grant.with_grant_option,
            grant_option_only: false,
            cascade: false,
        });
    }
    let (table, columns) = grant_parts(&grant.privileges)?;
    Ok(ParsedAcl {
        grant: true,
        table,
        columns,
        schema_usage: false,
        schema_create: false,
        database: None,
        target: parse_targets(grant.objects.as_ref(), database, context)?,
        grantees: parse_grantees(&grant.grantees)?,
        grant_option: grant.with_grant_option,
        grant_option_only: false,
        cascade: false,
    })
}

fn parse_revoke(
    revoke: &Revoke,
    database: &str,
    context: &SessionContext,
) -> PgWireResult<ParsedAcl> {
    let grant_option_only = match revoke.granted_by.as_ref() {
        Some(ident) if ident.value == GRANT_OPTION_SENTINEL => true,
        Some(_) => {
            return Err(feature_not_supported(
                "GRANTED BY is not supported".to_string(),
            ));
        }
        None => false,
    };
    if matches!(revoke.objects.as_ref(), Some(GrantObjects::Databases(_))) {
        let database_action = database_privileges(&revoke.privileges, false)?;
        return Ok(ParsedAcl {
            grant: false,
            table: None,
            columns: Vec::new(),
            schema_usage: false,
            schema_create: false,
            database: Some(database_action),
            target: parse_targets(revoke.objects.as_ref(), database, context)?,
            grantees: parse_grantees(&revoke.grantees)?,
            grant_option: false,
            grant_option_only,
            cascade: matches!(
                revoke.cascade,
                Some(datafusion::sql::sqlparser::ast::CascadeOption::Cascade)
            ),
        });
    }
    if matches!(revoke.objects.as_ref(), Some(GrantObjects::Schemas(_))) {
        let (schema_usage, schema_create) =
            schema_privileges(&revoke.privileges, "REVOKE")?;
        return Ok(ParsedAcl {
            grant: false,
            table: None,
            columns: Vec::new(),
            schema_usage,
            schema_create,
            database: None,
            target: parse_targets(revoke.objects.as_ref(), database, context)?,
            grantees: parse_grantees(&revoke.grantees)?,
            grant_option: false,
            grant_option_only,
            cascade: matches!(
                revoke.cascade,
                Some(datafusion::sql::sqlparser::ast::CascadeOption::Cascade)
            ),
        });
    }
    let (table, columns) = revoke_parts(&revoke.privileges)?;
    Ok(ParsedAcl {
        grant: false,
        table,
        columns,
        schema_usage: false,
        schema_create: false,
        database: None,
        target: parse_targets(revoke.objects.as_ref(), database, context)?,
        grantees: parse_grantees(&revoke.grantees)?,
        grant_option: false,
        grant_option_only,
        cascade: matches!(
            revoke.cascade,
            Some(datafusion::sql::sqlparser::ast::CascadeOption::Cascade)
        ),
    })
}

fn column_names(columns: &[Ident]) -> PgWireResult<Vec<String>> {
    if columns.is_empty() {
        return Err(feature_not_supported(
            "a column privilege needs at least one column".to_string(),
        ));
    }
    columns.iter().map(normalize_column_ident).collect()
}

/// `CONNECT`/`TEMPORARY`/`CREATE`/`ALL` for an `ON DATABASE` statement.
/// `CONNECT` and `TEMPORARY` map to namespace read (`ro`), `CREATE` and `ALL`
/// to namespace write (`rw`), matching `has_database_privilege`.
fn database_privileges(privileges: &Privileges, grant: bool) -> PgWireResult<AclAction> {
    let mut read = false;
    let mut write = false;
    let mut all = false;
    match privileges {
        Privileges::All { .. } => all = true,
        Privileges::Actions(actions) => {
            for action in actions {
                match action {
                    Action::Connect | Action::Temporary => read = true,
                    Action::Create { .. } => write = true,
                    other => {
                        return Err(feature_not_supported(format!(
                            "GRANT/REVOKE ON DATABASE supports only CONNECT, \
                             TEMPORARY, CREATE or ALL; privilege {other} is not \
                             a database privilege"
                        )));
                    }
                }
            }
        }
    }
    if !read && !write && !all {
        return Err(feature_not_supported(
            "GRANT/REVOKE ON DATABASE requires CONNECT, TEMPORARY, CREATE or ALL"
                .to_string(),
        ));
    }
    if grant {
        Ok(AclAction::Grant(if write || all {
            Privilege::Write
        } else {
            Privilege::Read
        }))
    } else if all || read {
        Ok(AclAction::Revoke(AclRevokeScope::All))
    } else {
        Ok(AclAction::Revoke(AclRevokeScope::Write))
    }
}

/// USAGE/CREATE/ALL for an `ON SCHEMA` statement. Returns `(usage, create)`.
fn schema_privileges(privileges: &Privileges, verb: &str) -> PgWireResult<(bool, bool)> {
    let (mut usage, mut create) = (false, false);
    match privileges {
        Privileges::All { .. } => {
            usage = true;
            create = true;
        }
        Privileges::Actions(actions) => {
            for action in actions {
                match action {
                    Action::Usage => usage = true,
                    Action::Create { .. } => create = true,
                    other => {
                        return Err(feature_not_supported(format!(
                            "{verb} ON SCHEMA supports only USAGE, CREATE or ALL; \
                             privilege {other} is not a schema privilege"
                        )));
                    }
                }
            }
        }
    }
    if !usage && !create {
        return Err(feature_not_supported(format!(
            "{verb} ON SCHEMA requires USAGE, CREATE or ALL"
        )));
    }
    Ok((usage, create))
}

fn grant_parts(
    privileges: &Privileges,
) -> PgWireResult<(Option<AclAction>, Vec<ColumnSpec>)> {
    let mut read = false;
    let mut write = false;
    let mut columns = Vec::new();
    match privileges {
        Privileges::All { .. } => write = true,
        Privileges::Actions(actions) => {
            for action in actions {
                match action {
                    Action::Select { columns: None } => read = true,
                    Action::Select {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Grant {
                            privilege: ColumnPrivilegeKind::Select,
                            columns: column_names(cols)?,
                        });
                    }
                    Action::Insert { columns: None }
                    | Action::Update { columns: None }
                    | Action::Delete
                    | Action::Truncate => write = true,
                    Action::Insert {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Grant {
                            privilege: ColumnPrivilegeKind::Insert,
                            columns: column_names(cols)?,
                        });
                    }
                    Action::Update {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Grant {
                            privilege: ColumnPrivilegeKind::Update,
                            columns: column_names(cols)?,
                        });
                    }
                    other => return Err(unsupported_privilege(other)),
                }
            }
        }
    }
    let table = if write {
        Some(AclAction::Grant(Privilege::Write))
    } else if read {
        Some(AclAction::Grant(Privilege::Read))
    } else {
        None
    };
    Ok((table, columns))
}

fn revoke_parts(
    privileges: &Privileges,
) -> PgWireResult<(Option<AclAction>, Vec<ColumnSpec>)> {
    let mut all = false;
    let mut read = false;
    let mut write = false;
    let mut columns = Vec::new();
    match privileges {
        Privileges::All { .. } => all = true,
        Privileges::Actions(actions) => {
            for action in actions {
                match action {
                    Action::Select { columns: None } => read = true,
                    Action::Select {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Revoke {
                            privilege: Some(ColumnPrivilegeKind::Select),
                            columns: column_names(cols)?,
                        });
                    }
                    Action::Insert { columns: None }
                    | Action::Update { columns: None }
                    | Action::Delete
                    | Action::Truncate => write = true,
                    Action::Insert {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Revoke {
                            privilege: Some(ColumnPrivilegeKind::Insert),
                            columns: column_names(cols)?,
                        });
                    }
                    Action::Update {
                        columns: Some(cols),
                    } => {
                        columns.push(ColumnSpec::Revoke {
                            privilege: Some(ColumnPrivilegeKind::Update),
                            columns: column_names(cols)?,
                        });
                    }
                    other => return Err(unsupported_privilege(other)),
                }
            }
        }
    }
    // Revoking SELECT (with or without write privileges) removes the whole
    // table grant: this model has no write-without-read state.
    let table = if all {
        Some(AclAction::Revoke(AclRevokeScope::All))
    } else if read {
        Some(AclAction::Revoke(AclRevokeScope::Read))
    } else if write {
        Some(AclAction::Revoke(AclRevokeScope::Write))
    } else {
        None
    };
    Ok((table, columns))
}

fn unsupported_privilege(action: &Action) -> PgWireError {
    feature_not_supported(format!(
        "privilege {action} is not supported for LakeSoul tables; use \
         SELECT, INSERT, UPDATE, DELETE, TRUNCATE or ALL"
    ))
}

fn parse_targets(
    objects: Option<&GrantObjects>,
    database: &str,
    context: &SessionContext,
) -> PgWireResult<Target> {
    let Some(objects) = objects else {
        return Err(feature_not_supported(
            "GRANT/REVOKE requires ON <table> or \
             ON ALL TABLES IN SCHEMA <schema>"
                .to_string(),
        ));
    };
    match objects {
        GrantObjects::Tables(names) => {
            let mut tables = Vec::new();
            let mut seen = HashSet::with_capacity(names.len());
            for name in names {
                let table = match target_table(
                    context,
                    database,
                    name,
                    crate::ddl::NameUse::Lookup,
                )? {
                    crate::ddl::ResolvedName::Found(table) => table,
                    crate::ddl::ResolvedName::Missing => {
                        return Err(user_error(
                            UNDEFINED_TABLE,
                            format!("relation \"{name}\" does not exist"),
                        ));
                    }
                };
                if seen.insert(table.qualified()) {
                    tables.push(table);
                }
            }
            if tables.is_empty() {
                return Err(feature_not_supported(
                    "GRANT/REVOKE requires at least one table".to_string(),
                ));
            }
            Ok(Target::Tables(tables))
        }
        GrantObjects::AllTablesInSchema { schemas } => {
            let mut parsed = Vec::with_capacity(schemas.len());
            for schema in schemas {
                match name_parts(schema)?.as_slice() {
                    [schema] => {
                        crate::ddl::validate_schema_name(schema)?;
                        if !parsed.iter().any(|existing| existing == schema) {
                            parsed.push(schema.clone());
                        }
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "cross-database GRANT/REVOKE is not supported".to_string(),
                        ));
                    }
                }
            }
            Ok(Target::AllTablesInSchema(parsed))
        }
        GrantObjects::Schemas(names) => {
            let mut parsed = Vec::with_capacity(names.len());
            for schema in names {
                match name_parts(schema)?.as_slice() {
                    [schema] => {
                        crate::ddl::validate_schema_name(schema)?;
                        if !parsed.iter().any(|existing| existing == schema) {
                            parsed.push(schema.clone());
                        }
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "cross-database GRANT/REVOKE is not supported".to_string(),
                        ));
                    }
                }
            }
            if parsed.is_empty() {
                return Err(feature_not_supported(
                    "GRANT/REVOKE requires at least one schema".to_string(),
                ));
            }
            Ok(Target::Schemas(parsed))
        }
        GrantObjects::Databases(names) => {
            let mut parsed = Vec::with_capacity(names.len());
            for database in names {
                match name_parts(database)?.as_slice() {
                    [database] => {
                        if !parsed.iter().any(|existing| existing == database) {
                            parsed.push(database.clone());
                        }
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "GRANT/REVOKE ON DATABASE accepts one database name"
                                .to_string(),
                        ));
                    }
                }
            }
            if parsed.is_empty() {
                return Err(feature_not_supported(
                    "GRANT/REVOKE requires at least one database".to_string(),
                ));
            }
            Ok(Target::Databases(parsed))
        }
        _ => Err(feature_not_supported(
            "only tables, ALL TABLES IN SCHEMA <schema>, SCHEMA <schema> and \
             DATABASE <database> are supported"
                .to_string(),
        )),
    }
}

fn parse_grantees(grantees: &[Grantee]) -> PgWireResult<Vec<GranteeSpec>> {
    let mut parsed = Vec::with_capacity(grantees.len());
    for grantee in grantees {
        match grantee.grantee_type {
            GranteesType::Public => parsed.push(GranteeSpec::Public),
            GranteesType::None | GranteesType::User | GranteesType::Role => {
                let Some(name) = &grantee.name else {
                    return Err(feature_not_supported(
                        "a grantee name is required".to_string(),
                    ));
                };
                parsed.push(grantee_name(name)?);
            }
            GranteesType::Group => {
                return Err(feature_not_supported(
                    "GROUP grants are not supported: group ACLs are not \
                     implemented"
                        .to_string(),
                ));
            }
            _ => {
                return Err(feature_not_supported(
                    "only users, roles and PUBLIC can be grantees".to_string(),
                ));
            }
        }
    }
    if parsed.is_empty() {
        return Err(feature_not_supported(
            "GRANT/REVOKE requires at least one grantee".to_string(),
        ));
    }
    Ok(parsed)
}

fn grantee_name(name: &GranteeName) -> PgWireResult<GranteeSpec> {
    let parts = match name {
        GranteeName::ObjectName(name) => name
            .0
            .iter()
            .map(grantee_part)
            .collect::<PgWireResult<Vec<_>>>()?,
        GranteeName::UserHost { .. } => {
            return Err(feature_not_supported(
                "the user@host grantee form is not supported".to_string(),
            ));
        }
    };
    match parts.as_slice() {
        [user] => Ok(GranteeSpec::User {
            domain: None,
            name: user.clone(),
        }),
        [domain, user] => Ok(GranteeSpec::User {
            domain: Some(domain.clone()),
            name: user.clone(),
        }),
        _ => Err(feature_not_supported(
            "a grantee must be a user or domain.user".to_string(),
        )),
    }
}

fn grantee_part(part: &ObjectNamePart) -> PgWireResult<String> {
    let ObjectNamePart::Identifier(ident) = part else {
        return Err(feature_not_supported(
            "this grantee name form is not supported".to_string(),
        ));
    };
    grantee_ident(ident)
}

/// PostgreSQL folds unquoted identifiers and preserves quoted ones. Grantee
/// names come from JWTs and are not restricted to SQL identifier characters,
/// so unlike table names they are not passed through [`crate::ddl`]'s
/// `normalize_ident`.
fn grantee_ident(ident: &Ident) -> PgWireResult<String> {
    let value = if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    };
    if value.is_empty() || value.contains('\0') {
        return Err(user_error("42601", "invalid grantee name"));
    }
    Ok(value)
}

fn build_changes(
    parsed: &ParsedAcl,
    tables: &[TableAccess],
    granted_by: &str,
    session_domain: &str,
    roles: &crate::role_catalog::RoleDirectory,
) -> PgWireResult<Vec<AclChange>> {
    let mut changes = Vec::new();
    for table in tables {
        // The owner/space-admin bypass applies only inside the table's own
        // domain; a delegated grantor has no domain restriction beyond the
        // cross-domain write rule below.
        let privileged = table.can_ddl() && table.domain == session_domain;
        for grantee in &parsed.grantees {
            let (mut grantee_kind, mut grantee_domain, grantee_name) =
                grantee.resolve(&table.domain);
            // A non-login PostgreSQL role is a group; its members inherit the
            // grant through pg_has_role. A login user keeps the direct user
            // row so existing per-user catalog output is unchanged.
            if grantee_kind == AclGranteeKind::User
                && roles
                    .role_by_name(&grantee_name)
                    .is_some_and(|role| !role.can_login)
            {
                grantee_kind = AclGranteeKind::Group;
                grantee_domain = table.domain.clone();
            }
            if let Some(action) = parsed.table {
                match action {
                    AclAction::Grant(privilege) => {
                        if privilege == Privilege::Write && grantee_domain != table.domain
                        {
                            return Err(feature_not_supported(
                                "a cross-domain grant can only be read-only; \
                                 grant SELECT instead"
                                    .to_string(),
                            ));
                        }
                        changes.push(AclChange::GrantTable {
                            table_id: table.table_id.clone(),
                            grantee_domain: grantee_domain.clone(),
                            grantee_kind,
                            grantee: grantee_name.clone(),
                            privilege,
                            select_grant_option: parsed.grant_option
                                && privilege.can_read(),
                            write_grant_option: parsed.grant_option
                                && privilege.can_write(),
                            granted_by: granted_by.to_string(),
                        });
                    }
                    AclAction::Revoke(scope) => {
                        changes.push(AclChange::RevokeTable {
                            table_id: table.table_id.clone(),
                            grantee_domain: grantee_domain.clone(),
                            grantee_kind,
                            grantee: grantee_name.clone(),
                            scope,
                            grant_option_only: parsed.grant_option_only,
                            cascade: parsed.cascade,
                            privileged,
                            granted_by: granted_by.to_string(),
                        });
                    }
                }
            }
            for spec in &parsed.columns {
                match spec {
                    ColumnSpec::Grant { privilege, columns } => {
                        if *privilege != ColumnPrivilegeKind::Select
                            && grantee_domain != table.domain
                        {
                            return Err(feature_not_supported(
                                "a cross-domain column grant can only be SELECT"
                                    .to_string(),
                            ));
                        }
                        for column in columns {
                            changes.push(AclChange::GrantColumn {
                                table_id: table.table_id.clone(),
                                grantee_domain: grantee_domain.clone(),
                                grantee_kind,
                                grantee: grantee_name.clone(),
                                column: column.clone(),
                                privilege: *privilege,
                                grant_option: parsed.grant_option,
                                granted_by: granted_by.to_string(),
                            });
                        }
                    }
                    ColumnSpec::Revoke { privilege, columns } => {
                        for column in columns {
                            changes.push(AclChange::RevokeColumn {
                                table_id: table.table_id.clone(),
                                grantee_domain: grantee_domain.clone(),
                                grantee_kind,
                                grantee: grantee_name.clone(),
                                column: column.clone(),
                                privilege: *privilege,
                                grant_option_only: parsed.grant_option_only,
                                cascade: parsed.cascade,
                                privileged,
                                granted_by: granted_by.to_string(),
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(changes)
}

/// Resolve a table for GRANT/REVOKE: it must exist, be visible, and take an
/// ACL. Delegation is checked separately per requested privilege.
fn require_visible(
    access: Option<TableAccess>,
    table: &str,
) -> PgWireResult<TableAccess> {
    let Some(access) = access else {
        return Err(invisible(table));
    };
    if !access.is_visible() {
        return Err(invisible(table));
    }
    if access.is_public() {
        return Err(feature_not_supported(format!(
            "table \"{table}\" is public and takes no ACL"
        )));
    }
    Ok(access)
}

fn build_namespace_changes(
    grantees: &[GranteeSpec],
    action: AclAction,
    access: &lakesoul_metadata::acl::NamespaceAccess,
    granted_by: &str,
    roles: &crate::role_catalog::RoleDirectory,
) -> PgWireResult<Vec<NamespaceAclChange>> {
    let mut changes = Vec::with_capacity(grantees.len());
    for grantee in grantees {
        let (mut grantee_kind, mut grantee_domain, grantee_name) =
            grantee.resolve(&access.domain);
        if grantee_domain != access.domain {
            return Err(feature_not_supported(
                "a database grant must be in the database's own domain; \
                 use a role or a bare user name"
                    .to_string(),
            ));
        }
        if grantee_kind == AclGranteeKind::User
            && roles
                .role_by_name(&grantee_name)
                .is_some_and(|role| !role.can_login)
        {
            grantee_kind = AclGranteeKind::Group;
            grantee_domain = access.domain.clone();
        }
        match action {
            AclAction::Grant(privilege) => changes.push(NamespaceAclChange::Grant {
                namespace: access.namespace.clone(),
                grantee_domain,
                grantee_kind,
                grantee: grantee_name,
                privilege,
                granted_by: granted_by.to_string(),
            }),
            AclAction::Revoke(scope) => changes.push(NamespaceAclChange::Revoke {
                namespace: access.namespace.clone(),
                grantee_domain,
                grantee_kind,
                grantee: grantee_name,
                scope,
                granted_by: granted_by.to_string(),
            }),
        }
    }
    Ok(changes)
}

fn build_schema_changes(
    parsed: &ParsedAcl,
    accesses: &[SchemaAccess],
    granted_by: &str,
    session_domain: &str,
    roles: &crate::role_catalog::RoleDirectory,
) -> PgWireResult<Vec<SchemaAclChange>> {
    let mut changes = Vec::new();
    for access in accesses {
        let privileged = access.can_ddl() && access.domain == session_domain;
        for grantee in &parsed.grantees {
            let (mut grantee_kind, mut grantee_domain, grantee_name) =
                grantee.resolve(&access.domain);
            if grantee_kind == AclGranteeKind::User
                && roles
                    .role_by_name(&grantee_name)
                    .is_some_and(|role| !role.can_login)
            {
                grantee_kind = AclGranteeKind::Group;
                grantee_domain = access.domain.clone();
            }
            if parsed.grant {
                if parsed.schema_create && grantee_domain != access.domain {
                    return Err(feature_not_supported(
                        "a cross-domain schema grant can only be USAGE; \
                         grant CREATE to a role in the schema's domain instead"
                            .to_string(),
                    ));
                }
                changes.push(SchemaAclChange::Grant {
                    namespace: access.namespace.clone(),
                    schema: access.schema.clone(),
                    grantee_domain,
                    grantee_kind,
                    grantee: grantee_name,
                    usage: parsed.schema_usage,
                    create_priv: parsed.schema_create,
                    usage_grant_option: parsed.grant_option && parsed.schema_usage,
                    create_grant_option: parsed.grant_option && parsed.schema_create,
                    granted_by: granted_by.to_string(),
                });
            } else {
                changes.push(SchemaAclChange::Revoke {
                    namespace: access.namespace.clone(),
                    schema: access.schema.clone(),
                    grantee_domain,
                    grantee_kind,
                    grantee: grantee_name,
                    usage: parsed.schema_usage,
                    create_priv: parsed.schema_create,
                    grant_option_only: parsed.grant_option_only,
                    cascade: parsed.cascade,
                    privileged,
                    granted_by: granted_by.to_string(),
                });
            }
        }
    }
    Ok(changes)
}

/// Check that the effective user may perform the statement on this schema.
///
/// The owner or a domain administrator acting in the schema's domain may
/// grant and revoke anything. Otherwise a GRANT needs the matching explicit
/// grant option; a `REVOKE GRANT OPTION FOR` needs the option it removes;
/// and a plain REVOKE is checked against the stored grantor chain in
/// `apply_schema_acl_changes`.
fn require_schema_grantable(
    access: &SchemaAccess,
    parsed: &ParsedAcl,
    session_domain: &str,
) -> PgWireResult<()> {
    if access.can_ddl() && access.domain == session_domain {
        return Ok(());
    }
    let deny = || {
        user_error(
            INSUFFICIENT_PRIVILEGE,
            format!("permission denied for schema {}", access.schema),
        )
    };
    if parsed.grant {
        if parsed.schema_usage && !(access.usage_granted && access.usage_grant_option) {
            return Err(deny());
        }
        if parsed.schema_create && !(access.create_granted && access.create_grant_option)
        {
            return Err(deny());
        }
        return Ok(());
    }
    if parsed.grant_option_only {
        let usage_ok =
            !parsed.schema_usage || (access.usage_granted && access.usage_grant_option);
        let create_ok = !parsed.schema_create
            || (access.create_granted && access.create_grant_option);
        let allowed = if parsed.schema_usage && parsed.schema_create {
            usage_ok || create_ok
        } else if parsed.schema_usage {
            usage_ok
        } else {
            create_ok
        };
        if !allowed {
            return Err(deny());
        }
    }
    Ok(())
}

/// Check that the effective user may perform the statement on this table.
///
/// The owner or a space admin acting in the table's domain may grant and
/// revoke anything. Otherwise a GRANT needs the matching table or column
/// `WITH GRANT OPTION`; a `REVOKE GRANT OPTION FOR` needs the option it
/// removes; and a plain REVOKE is checked against the stored grantor chain in
/// `apply_acl_changes`.
fn require_grantable(
    table: &TableAccess,
    parsed: &ParsedAcl,
    session_domain: &str,
    _actor: &str,
) -> PgWireResult<()> {
    if table.can_ddl() && table.domain == session_domain {
        return Ok(());
    }
    let name = format!("{}.{}", table.schema, table.table);
    let deny = || {
        user_error(
            INSUFFICIENT_PRIVILEGE,
            format!("permission denied for table {name}"),
        )
    };
    if parsed.grant {
        if let Some(AclAction::Grant(privilege)) = parsed.table
            && !table.table_grantable(privilege)
        {
            return Err(deny());
        }
        for spec in &parsed.columns {
            if let ColumnSpec::Grant { privilege, columns } = spec {
                for column in columns {
                    if !table.column_grantable(column, *privilege) {
                        return Err(deny());
                    }
                }
            }
        }
        return Ok(());
    }
    if parsed.grant_option_only {
        if let Some(AclAction::Revoke(scope)) = parsed.table {
            let read = matches!(scope, AclRevokeScope::All | AclRevokeScope::Read);
            let write = matches!(scope, AclRevokeScope::All | AclRevokeScope::Write);
            let read_ok = !read || table.table_grantable(Privilege::Read);
            let write_ok = !write || table.table_grantable(Privilege::Write);
            let allowed = match scope {
                // PostgreSQL revokes whichever options exist; ALL does not
                // fail just because one class was never grantable.
                AclRevokeScope::All => read_ok || write_ok,
                AclRevokeScope::Read => read_ok,
                AclRevokeScope::Write => write_ok,
            };
            if !allowed {
                return Err(deny());
            }
        }
        for spec in &parsed.columns {
            if let ColumnSpec::Revoke { privilege, columns } = spec {
                for column in columns {
                    let allowed = match privilege {
                        Some(kind) => table.column_grantable(column, *kind),
                        None => {
                            table.table_grantable(Privilege::Read)
                                || table.table_grantable(Privilege::Write)
                                || table.columns.any_grant_option()
                        }
                    };
                    if !allowed {
                        return Err(deny());
                    }
                }
            }
        }
        return Ok(());
    }
    // A full revoke is authorized against the grant row in the metadata
    // layer: the owner may revoke any grant, a grantor may revoke rows they
    // issued, and a user may revoke their own direct grant. A role grant is
    // not self-revocable.
    Ok(())
}

fn invisible(table: &str) -> PgWireError {
    user_error(
        UNDEFINED_TABLE,
        format!("relation \"{table}\" does not exist"),
    )
}

fn is_open_domain(domain: &str) -> bool {
    matches!(domain, "public" | "lake-public")
}

fn acl_write_error(error: LakeSoulMetaDataError) -> PgWireError {
    match error {
        LakeSoulMetaDataError::PermissionDenied(message) => {
            user_error(INSUFFICIENT_PRIVILEGE, message)
        }
        LakeSoulMetaDataError::NotFound(message) => user_error(UNDEFINED_TABLE, message),
        LakeSoulMetaDataError::DependentObjects(message) => user_error("2BP01", message),
        other => user_error("XX000", format!("updating table ACLs failed: {other}")),
    }
}

fn acl_refresh_error(error: impl std::fmt::Display) -> PgWireError {
    user_error("XX000", format!("refreshing table ACLs failed: {error}"))
}

fn role_grant_error(error: LakeSoulMetaDataError) -> PgWireError {
    match error {
        LakeSoulMetaDataError::PermissionDenied(message) => {
            user_error(INSUFFICIENT_PRIVILEGE, message)
        }
        LakeSoulMetaDataError::NotFound(message) => user_error("42704", message),
        LakeSoulMetaDataError::AlreadyExists(message) => user_error("42710", message),
        other => user_error("XX000", format!("updating role membership failed: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    #[test]
    fn rewrites_role_grants_without_touching_privileges() {
        assert_eq!(
            rewrite_role_grant("GRANT team_a TO bob").as_deref(),
            Some("GRANT ROLE team_a TO bob")
        );
        assert_eq!(
            rewrite_role_grant("REVOKE team_a FROM bob").as_deref(),
            Some("REVOKE ROLE team_a FROM bob")
        );
        assert!(
            rewrite_role_grant("GRANT INSERT, UPDATE ON t TO bob").is_none(),
            "a privilege list must not become a role grant"
        );
        assert!(
            rewrite_role_grant("GRANT SELECT ON t TO bob").is_none(),
            "SELECT must stay a privilege"
        );
        assert!(
            rewrite_role_grant("GRANT ROLE team_a TO bob").is_none(),
            "an explicit ROLE keyword is already in the parser form"
        );
    }

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .expect("parse")
            .into_iter()
            .next()
            .expect("one statement")
    }

    fn parse_acl_test(sql: &str) -> Option<PgWireResult<ParsedAcl>> {
        let sql = rewrite_revoke_grant_option(sql).unwrap_or_else(|| sql.to_string());
        parse_acl(&parse(&sql), "default", &SessionContext::new())
    }

    #[test]
    fn parses_the_supported_table_subset() {
        let parsed = parse_acl_test("GRANT SELECT ON t TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.table,
            Some(AclAction::Grant(Privilege::Read))
        ));
        assert!(matches!(
            parsed.target,
            Target::Tables(ref names)
                if names.len() == 1
                    && names[0].schema == "public"
                    && names[0].table == "t"
        ));
        assert_eq!(
            parsed.grantees,
            vec![GranteeSpec::User {
                domain: None,
                name: "bob".into()
            }]
        );

        let parsed =
            parse_acl_test("GRANT ALL PRIVILEGES ON public.t TO team_b.carol, PUBLIC")
                .expect("grant")
                .expect("valid");
        assert!(matches!(
            parsed.table,
            Some(AclAction::Grant(Privilege::Write))
        ));
        assert_eq!(
            parsed.grantees,
            vec![
                GranteeSpec::User {
                    domain: Some("team_b".into()),
                    name: "carol".into()
                },
                GranteeSpec::Public
            ]
        );

        let parsed = parse_acl_test("GRANT SELECT ON ALL TABLES IN SCHEMA public TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.target,
            Target::AllTablesInSchema(ref schemas)
                if schemas == &["public".to_string()]
        ));

        let parsed = parse_acl_test("GRANT SELECT ON marts.t TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.target,
            Target::Tables(ref names)
                if names.len() == 1
                    && names[0].schema == "marts"
                    && names[0].table == "t"
        ));

        let parsed = parse_acl_test("GRANT SELECT ON ALL TABLES IN SCHEMA marts TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.target,
            Target::AllTablesInSchema(ref schemas)
                if schemas == &["marts".to_string()]
        ));
    }

    #[test]
    fn parses_schema_privileges() {
        let parsed = parse_acl_test("GRANT USAGE ON SCHEMA marts TO bob")
            .expect("grant")
            .expect("valid");
        assert!(parsed.schema_usage && !parsed.schema_create);
        assert!(matches!(
            parsed.target,
            Target::Schemas(ref schemas) if schemas == &["marts".to_string()]
        ));

        let parsed = parse_acl_test("GRANT CREATE ON SCHEMA marts TO bob")
            .expect("grant")
            .expect("valid");
        assert!(!parsed.schema_usage && parsed.schema_create);

        let parsed = parse_acl_test("GRANT ALL PRIVILEGES ON SCHEMA marts TO PUBLIC")
            .expect("grant")
            .expect("valid");
        assert!(parsed.schema_usage && parsed.schema_create);
        assert_eq!(parsed.grantees, vec![GranteeSpec::Public]);

        let parsed = parse_acl_test("REVOKE USAGE ON SCHEMA marts FROM PUBLIC")
            .expect("revoke")
            .expect("valid");
        assert!(parsed.schema_usage && !parsed.schema_create && !parsed.grant);

        let parsed =
            parse_acl_test("GRANT SELECT ON SCHEMA marts TO bob").expect("grant");
        assert!(parsed.is_err(), "SELECT is not a schema privilege");
    }

    #[test]
    fn parses_database_privileges() {
        let parsed = parse_acl_test("GRANT CONNECT ON DATABASE db TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.database,
            Some(AclAction::Grant(Privilege::Read))
        ));
        assert!(matches!(
            parsed.target,
            Target::Databases(ref names) if names == &["db".to_string()]
        ));

        let parsed = parse_acl_test("GRANT CREATE, TEMPORARY ON DATABASE db TO bob")
            .expect("grant")
            .expect("valid");
        assert!(matches!(
            parsed.database,
            Some(AclAction::Grant(Privilege::Write))
        ));

        let parsed = parse_acl_test("REVOKE ALL PRIVILEGES ON DATABASE db FROM bob")
            .expect("revoke")
            .expect("valid");
        assert!(matches!(
            parsed.database,
            Some(AclAction::Revoke(AclRevokeScope::All))
        ));

        let parsed = parse_acl_test("REVOKE CREATE ON DATABASE db FROM bob")
            .expect("revoke")
            .expect("valid");
        assert!(matches!(
            parsed.database,
            Some(AclAction::Revoke(AclRevokeScope::Write))
        ));

        let parsed = parse_acl_test("GRANT SELECT ON DATABASE db TO bob").expect("grant");
        assert!(parsed.is_err(), "SELECT is not a database privilege");
    }

    #[test]
    fn collapses_revoke_privileges() {
        let revoke =
            |sql: &str| parse_acl_test(sql).expect("revoke").expect("valid").table;
        assert!(matches!(
            revoke("REVOKE ALL ON t FROM bob"),
            Some(AclAction::Revoke(AclRevokeScope::All))
        ));
        assert!(matches!(
            revoke("REVOKE SELECT ON t FROM bob"),
            Some(AclAction::Revoke(AclRevokeScope::Read))
        ));
        assert!(matches!(
            revoke("REVOKE INSERT, UPDATE ON t FROM bob"),
            Some(AclAction::Revoke(AclRevokeScope::Write))
        ));
        assert!(matches!(
            revoke("REVOKE SELECT, INSERT ON t FROM bob"),
            Some(AclAction::Revoke(AclRevokeScope::Read))
        ));
    }

    #[test]
    fn parses_column_privileges() {
        let parsed =
            parse_acl_test("GRANT SELECT (id, status), UPDATE (status) ON t TO bob")
                .expect("grant")
                .expect("valid");
        assert!(parsed.table.is_none());
        assert_eq!(parsed.columns.len(), 2);
        assert!(matches!(
            &parsed.columns[0],
            ColumnSpec::Grant {
                privilege: ColumnPrivilegeKind::Select,
                columns,
            } if columns == &["id".to_string(), "status".to_string()]
        ));
        assert!(matches!(
            &parsed.columns[1],
            ColumnSpec::Grant {
                privilege: ColumnPrivilegeKind::Update,
                columns,
            } if columns == &["status".to_string()]
        ));

        let parsed = parse_acl_test("REVOKE SELECT (status) ON t FROM bob")
            .expect("revoke")
            .expect("valid");
        assert!(parsed.table.is_none());
        assert!(matches!(
            &parsed.columns[0],
            ColumnSpec::Revoke {
                privilege: Some(ColumnPrivilegeKind::Select),
                columns,
            } if columns == &["status".to_string()]
        ));
    }

    #[test]
    fn parses_grant_option_and_revoke_cascade() {
        // The compatibility parser has no `REVOKE GRANT OPTION FOR` node;
        // the SQL rewrite moves a trailing cascade behind the sentinel.
        assert_eq!(
            rewrite_revoke_grant_option(
                "REVOKE GRANT OPTION FOR SELECT ON t FROM bob CASCADE"
            )
            .as_deref(),
            Some(concat!(
                "REVOKE SELECT ON t FROM bob GRANTED BY ",
                "__lakesoul_grant_option_for__ CASCADE"
            ))
        );
        assert_eq!(
            rewrite_revoke_grant_option(
                "revoke grant option for select (a) on t from bob;"
            )
            .as_deref(),
            Some(concat!(
                "REVOKE select (a) on t from bob GRANTED BY ",
                "__lakesoul_grant_option_for__;"
            ))
        );
        assert!(rewrite_revoke_grant_option("REVOKE SELECT ON t FROM bob").is_none());

        let parsed = parse_acl_test("GRANT SELECT ON t TO bob WITH GRANT OPTION")
            .expect("grant")
            .expect("valid");
        assert!(parsed.grant_option);
        assert!(!parsed.grant_option_only);
        assert!(!parsed.cascade);

        let parsed = parse_acl_test("GRANT SELECT (id) ON t TO bob WITH GRANT OPTION")
            .expect("column grant")
            .expect("valid");
        assert!(parsed.grant_option);
        assert!(matches!(
            &parsed.columns[0],
            ColumnSpec::Grant {
                privilege: ColumnPrivilegeKind::Select,
                ..
            }
        ));

        let parsed =
            parse_acl_test("REVOKE GRANT OPTION FOR SELECT ON t FROM bob CASCADE")
                .expect("revoke")
                .expect("valid");
        assert!(parsed.grant_option_only);
        assert!(parsed.cascade);
        assert!(matches!(
            parsed.table,
            Some(AclAction::Revoke(AclRevokeScope::Read))
        ));

        // PostgreSQL's default is RESTRICT.
        let parsed = parse_acl_test("REVOKE SELECT ON t FROM bob")
            .expect("revoke")
            .expect("valid");
        assert!(!parsed.grant_option_only);
        assert!(!parsed.cascade);
    }

    #[test]
    fn rejects_unsupported_clauses() {
        for sql in [
            "GRANT REFERENCES ON t TO bob",
            "GRANT INSERT ON t TO GROUP g",
            "GRANT SELECT ON DATABASE db TO bob",
        ] {
            let statement = parse(sql);
            let error = parse_acl(&statement, "default", &SessionContext::new())
                .expect("claimed")
                .expect_err(sql);
            assert!(
                matches!(error, PgWireError::UserError(_)),
                "{sql}: {error:?}"
            );
        }
    }

    #[test]
    fn grant_requires_rbac() {
        let error =
            validate_statement(&SessionContext::new(), TransactionStatus::Idle, "GRANT")
                .expect_err("no ACL session");
        match error {
            PgWireError::UserError(info) => assert_eq!(info.code, "0A000"),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn folds_unquoted_and_preserves_quoted_grantees() {
        let parsed = parse_acl_test("GRANT SELECT ON t TO Bob, \"Carol\"")
            .expect("grant")
            .expect("valid");
        assert_eq!(
            parsed.grantees,
            vec![
                GranteeSpec::User {
                    domain: None,
                    name: "bob".into()
                },
                GranteeSpec::User {
                    domain: None,
                    name: "Carol".into()
                }
            ]
        );
    }
}
