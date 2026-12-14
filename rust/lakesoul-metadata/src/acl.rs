// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Table and namespace ACL resolution.
//!
//! The metadata database is the source of truth for grants. This module keeps
//! the resolution rules in one place so the PostgreSQL RLS functions, the
//! pg-wire application layer and the S3 proxy answer the same question the same
//! way.
//!
//! Rules:
//! - `public` and `lake-public` tables are fully open.
//! - The table creator is the owner and always has rw.
//! - A space admin of the table's domain always has rw.
//! - An explicit user grant wins; a `none` grant hides the table.
//! - Without an explicit grant, a table in the user's own domain is ro.
//! - A table outside the user's domain is invisible unless explicitly granted
//!   ro (a legacy rw grant is clamped to ro).
//! - Namespaces follow the same shape; the same-domain default is rw because
//!   domain users may create tables. A cross-domain namespace is visible ro
//!   only when at least one of its tables is visible.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};

use chrono::{DateTime, Utc};

use crate::PUBLIC_PG_SCHEMA;
use crate::error::{LakeSoulMetaDataError, Result};
use crate::metadata_client::MetaDataClient;
use crate::pooled_client::{PgConnection, QueryType};

/// Effective permission of one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Privilege {
    /// Hidden from the user: pg-wire reports the relation as missing.
    #[default]
    None,
    /// Visible and readable.
    Read,
    /// Visible, readable and writable.
    Write,
}

impl Privilege {
    pub fn parse(value: &str) -> Self {
        match value {
            "rw" => Self::Write,
            "ro" => Self::Read,
            _ => Self::None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Read => "ro",
            Self::Write => "rw",
        }
    }

    pub fn can_read(self) -> bool {
        self >= Self::Read
    }

    pub fn can_write(self) -> bool {
        self == Self::Write
    }

    /// The more restrictive of two privileges (`ro` and `rw` -> `ro`).
    pub fn min(self, other: Self) -> Self {
        if (self as u8) <= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// Kind of principal an ACL row applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclGranteeKind {
    /// One user identified by `(grantee_domain, grantee)`.
    User,
    /// A PostgreSQL role; `grantee` is the role name.
    Group,
    /// Every user of `grantee_domain`; `grantee` is `*`.
    Domain,
}

impl AclGranteeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Group => "group",
            Self::Domain => "domain",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "group" => Self::Group,
            "domain" => Self::Domain,
            _ => Self::User,
        }
    }
}

/// Command a row policy applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyCommand {
    All,
    Select,
    Insert,
    Update,
    Delete,
}

impl PolicyCommand {
    pub fn parse(value: &str) -> Self {
        match value {
            "select" => Self::Select,
            "insert" => Self::Insert,
            "update" => Self::Update,
            "delete" => Self::Delete,
            _ => Self::All,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Select => "select",
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }

    /// Whether a policy written for `self` applies to `command`.
    pub fn covers(self, command: Self) -> bool {
        self == Self::All || self == command
    }
}

/// One principal a policy applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyRole {
    /// Every user that can see the table.
    Public,
    /// A user in the table's own domain.
    User { name: String },
    /// `domain.name`, a user in another domain.
    UserInDomain { domain: String, name: String },
}

impl PolicyRole {
    pub fn parse(value: &str) -> Self {
        if value.eq_ignore_ascii_case("public") {
            Self::Public
        } else if let Some((domain, name)) = value.split_once('.') {
            Self::UserInDomain {
                domain: domain.to_string(),
                name: name.to_string(),
            }
        } else {
            Self::User {
                name: value.to_string(),
            }
        }
    }

    pub fn as_str(&self) -> String {
        match self {
            Self::Public => "public".to_string(),
            Self::User { name } => name.clone(),
            Self::UserInDomain { domain, name } => format!("{domain}.{name}"),
        }
    }

    pub fn matches(
        &self,
        user: &str,
        domains: &[String],
        table_domain: &str,
        roles: &[String],
    ) -> bool {
        match self {
            Self::Public => true,
            Self::User { name } => {
                // A role target is global: membership is enough even when the
                // role member acts in another domain. A user target keeps the
                // same-domain rule used by table ACLs.
                roles.iter().any(|role| role == name)
                    || (name == user
                        && (is_public_domain(table_domain)
                            || domains.iter().any(|domain| domain == table_domain)))
            }
            Self::UserInDomain { domain, name } => {
                roles.iter().any(|role| role == name)
                    || (name == user
                        && domains.iter().any(|candidate| candidate == domain))
            }
        }
    }
}

/// One PostgreSQL-compatible row policy.
#[derive(Debug, Clone)]
pub struct RowPolicy {
    pub table_id: String,
    pub name: String,
    pub permissive: bool,
    pub command: PolicyCommand,
    /// Empty means `PUBLIC`.
    pub roles: Vec<PolicyRole>,
    pub using_expr: Option<String>,
    pub check_expr: Option<String>,
}

impl RowPolicy {
    pub fn applies_to(
        &self,
        user: &str,
        domains: &[String],
        table_domain: &str,
        role_names: &[String],
    ) -> bool {
        self.roles.is_empty()
            || self
                .roles
                .iter()
                .any(|role| role.matches(user, domains, table_domain, role_names))
    }
}

/// A column-level command. `DELETE`/`TRUNCATE` have no column form, matching
/// PostgreSQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnPrivilegeKind {
    Select,
    Insert,
    Update,
}

impl ColumnPrivilegeKind {
    pub fn parse(value: &str) -> Self {
        match value {
            "insert" => Self::Insert,
            "update" => Self::Update,
            _ => Self::Select,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Select => "select",
            Self::Insert => "insert",
            Self::Update => "update",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColumnPrivilegeSet {
    pub select: bool,
    pub insert: bool,
    pub update: bool,
    /// `WITH GRANT OPTION` for the matching command.
    pub select_grant_option: bool,
    pub insert_grant_option: bool,
    pub update_grant_option: bool,
}

/// The column grants one user holds on one table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnPrivileges {
    columns: HashMap<String, ColumnPrivilegeSet>,
    /// A domain-level column grant exists for the table's own domain. Such a
    /// grant replaces the implicit same-domain `ro` default, so
    /// `GRANT SELECT (col) TO PUBLIC` really exposes only `col`.
    domain_explicit: bool,
}

impl ColumnPrivileges {
    pub fn allows(&self, column: &str, kind: ColumnPrivilegeKind) -> bool {
        let Some(set) = self.columns.get(column) else {
            return false;
        };
        match kind {
            ColumnPrivilegeKind::Select => set.select,
            ColumnPrivilegeKind::Insert => set.insert,
            ColumnPrivilegeKind::Update => set.update,
        }
    }

    /// Whether the column grant carries `WITH GRANT OPTION` for `kind`.
    pub fn allows_with_grant_option(
        &self,
        column: &str,
        kind: ColumnPrivilegeKind,
    ) -> bool {
        let Some(set) = self.columns.get(column) else {
            return false;
        };
        match kind {
            ColumnPrivilegeKind::Select => set.select && set.select_grant_option,
            ColumnPrivilegeKind::Insert => set.insert && set.insert_grant_option,
            ColumnPrivilegeKind::Update => set.update && set.update_grant_option,
        }
    }

    /// Whether any column grant carries a grant option, so the holder may
    /// delegate at least one column privilege.
    pub fn any_grant_option(&self) -> bool {
        self.columns.values().any(|set| {
            (set.select && set.select_grant_option)
                || (set.insert && set.insert_grant_option)
                || (set.update && set.update_grant_option)
        })
    }

    /// The explicit column grants, for catalog views that list them.
    pub fn grants(&self) -> impl Iterator<Item = (&str, ColumnPrivilegeSet)> {
        self.columns
            .iter()
            .map(|(column, set)| (column.as_str(), *set))
    }

    pub fn any_select(&self) -> bool {
        self.columns.values().any(|set| set.select)
    }

    pub fn any_insert(&self) -> bool {
        self.columns.values().any(|set| set.insert)
    }

    pub fn any_update(&self) -> bool {
        self.columns.values().any(|set| set.update)
    }

    pub fn any_select_grant_option(&self) -> bool {
        self.columns
            .values()
            .any(|set| set.select && set.select_grant_option)
    }

    pub fn any_insert_grant_option(&self) -> bool {
        self.columns
            .values()
            .any(|set| set.insert && set.insert_grant_option)
    }

    pub fn any_update_grant_option(&self) -> bool {
        self.columns
            .values()
            .any(|set| set.update && set.update_grant_option)
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn domain_explicit(&self) -> bool {
        self.domain_explicit
    }

    pub fn grant(
        &mut self,
        column: &str,
        kind: ColumnPrivilegeKind,
        domain: bool,
        grant_option: bool,
    ) {
        let set = self.columns.entry(column.to_string()).or_default();
        match kind {
            ColumnPrivilegeKind::Select => {
                set.select = true;
                set.select_grant_option |= grant_option;
            }
            ColumnPrivilegeKind::Insert => {
                set.insert = true;
                set.insert_grant_option |= grant_option;
            }
            ColumnPrivilegeKind::Update => {
                set.update = true;
                set.update_grant_option |= grant_option;
            }
        }
        if domain {
            self.domain_explicit = true;
        }
    }

    pub fn revoke(&mut self, column: &str, kind: Option<ColumnPrivilegeKind>) {
        match kind {
            Some(ColumnPrivilegeKind::Select) => {
                if let Some(set) = self.columns.get_mut(column) {
                    set.select = false;
                    set.select_grant_option = false;
                }
            }
            Some(ColumnPrivilegeKind::Insert) => {
                if let Some(set) = self.columns.get_mut(column) {
                    set.insert = false;
                    set.insert_grant_option = false;
                }
            }
            Some(ColumnPrivilegeKind::Update) => {
                if let Some(set) = self.columns.get_mut(column) {
                    set.update = false;
                    set.update_grant_option = false;
                }
            }
            None => {
                self.columns.remove(column);
            }
        }
        if let Some(set) = self.columns.get(column)
            && !set.select
            && !set.insert
            && !set.update
        {
            self.columns.remove(column);
        }
    }

    /// Drop write grants, keeping SELECT. Used when a read-only namespace caps
    /// the table privilege.
    pub fn retain_select(&mut self) {
        self.columns.retain(|_, set| set.select);
        for set in self.columns.values_mut() {
            set.insert = false;
            set.update = false;
            set.insert_grant_option = false;
            set.update_grant_option = false;
        }
    }

    pub fn covers_all_select<'a>(&self, columns: impl Iterator<Item = &'a str>) -> bool {
        columns
            .into_iter()
            .all(|column| self.allows(column, ColumnPrivilegeKind::Select))
    }

    pub fn entries(&self) -> impl Iterator<Item = (&String, &ColumnPrivilegeSet)> {
        self.columns.iter()
    }
}

/// Which part of an existing table grant a `REVOKE` removes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclRevokeScope {
    /// Remove read and write: hide the table from a same-domain user, or
    /// delete a cross-domain grant.
    All,
    /// Remove read (and therefore write, which implies read in this model).
    Read,
    /// Remove write only, leaving read when it was granted.
    Write,
}

impl AclRevokeScope {
    fn includes_select(self) -> bool {
        matches!(self, Self::All | Self::Read)
    }

    fn includes_write(self) -> bool {
        matches!(self, Self::All | Self::Write)
    }
}

/// One atomic table ACL mutation.
#[derive(Debug, Clone)]
pub enum AclChange {
    /// Grant read (`ro`) or write (`rw`). Granting read to a user who already
    /// has write keeps write, matching PostgreSQL's additive GRANT.
    GrantTable {
        table_id: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        privilege: Privilege,
        /// `WITH GRANT OPTION` for SELECT.
        select_grant_option: bool,
        /// `WITH GRANT OPTION` for INSERT/UPDATE/DELETE/TRUNCATE.
        write_grant_option: bool,
        granted_by: String,
    },
    /// Revoke all, read, or write from one table grant.
    RevokeTable {
        table_id: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        scope: AclRevokeScope,
        /// `REVOKE GRANT OPTION FOR`: remove only the option, keep the grant.
        grant_option_only: bool,
        /// `CASCADE`: also revoke grants this grantee issued. The default is
        /// PostgreSQL's `RESTRICT`.
        cascade: bool,
        /// The caller owns or administers the table. A delegated grantor may
        /// only revoke rows they granted themselves.
        privileged: bool,
        granted_by: String,
    },
    /// Grant one column-level command (`select`, `insert` or `update`).
    GrantColumn {
        table_id: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        column: String,
        privilege: ColumnPrivilegeKind,
        grant_option: bool,
        granted_by: String,
    },
    /// Revoke one column-level command, or every command when `privilege` is
    /// `None`.
    RevokeColumn {
        table_id: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        column: String,
        privilege: Option<ColumnPrivilegeKind>,
        grant_option_only: bool,
        cascade: bool,
        privileged: bool,
        granted_by: String,
    },
}

impl AclChange {
    fn table_id(&self) -> &str {
        match self {
            Self::GrantTable { table_id, .. }
            | Self::RevokeTable { table_id, .. }
            | Self::GrantColumn { table_id, .. }
            | Self::RevokeColumn { table_id, .. } => table_id,
        }
    }
}

/// One atomic RLS/policy mutation.
#[derive(Debug, Clone)]
pub enum PolicyChange {
    /// Enable/disable RLS or FORCE on one table. `None` keeps the current
    /// value.
    SetTableRls {
        table_id: String,
        enabled: Option<bool>,
        forced: Option<bool>,
        updated_by: String,
    },
    CreatePolicy {
        policy: RowPolicy,
        created_by: String,
    },
    AlterPolicy {
        table_id: String,
        policy_name: String,
        new_name: Option<String>,
        /// `None` keeps the stored list; `Some` replaces it.
        roles: Option<Vec<PolicyRole>>,
        /// `None` keeps the stored expression; `Some(None)` clears it.
        using_expr: Option<Option<String>>,
        check_expr: Option<Option<String>>,
    },
    DropPolicy {
        table_id: String,
        policy_name: String,
        if_exists: bool,
    },
}

impl PolicyChange {
    fn table_id(&self) -> &str {
        match self {
            Self::SetTableRls { table_id, .. }
            | Self::AlterPolicy { table_id, .. }
            | Self::DropPolicy { table_id, .. } => table_id,
            Self::CreatePolicy { policy, .. } => &policy.table_id,
        }
    }
}

fn validate_policy_expression_fields(
    command: PolicyCommand,
    using_expr: Option<&str>,
    check_expr: Option<&str>,
) -> Result<()> {
    match command {
        PolicyCommand::Insert if using_expr.is_some() => {
            Err(LakeSoulMetaDataError::PermissionDenied(
                "INSERT policies take WITH CHECK, not USING".to_string(),
            ))
        }
        PolicyCommand::Select | PolicyCommand::Delete if check_expr.is_some() => {
            Err(LakeSoulMetaDataError::PermissionDenied(
                "SELECT/DELETE policies take USING, not WITH CHECK".to_string(),
            ))
        }
        _ => Ok(()),
    }
}

#[derive(Debug, Clone)]
pub struct NamespaceAccess {
    pub namespace: String,
    pub domain: String,
    pub creator: String,
    pub owner: bool,
    pub admin: bool,
    pub privilege: Privilege,
}

/// One PostgreSQL schema's ownership and effective access.
///
/// `public` is implicit: it is synthesized from the namespace access and has
/// no `pg.schemas` row. A custom schema is owned by its creator in the
/// creator's domain. With no explicit `pg.schema_acl` rows the legacy rules
/// apply: namespace readers may use it, but only the owner or a domain
/// administrator may create objects in it or drop it. Once explicit rows
/// exist, non-owner/non-admin access comes from those rows (the first grant
/// materializes a domain-wide USAGE row preserving the legacy default).
/// The namespace privilege remains an upper bound either way.
#[derive(Debug, Clone)]
pub struct SchemaAccess {
    pub namespace: String,
    pub schema: String,
    pub domain: String,
    pub creator: String,
    pub owner: bool,
    pub admin: bool,
    /// The session may see and use the schema.
    pub can_use: bool,
    /// The session may create objects in the schema.
    pub can_create: bool,
    /// Explicit `pg.schema_acl` rows exist for this schema.
    pub explicit: bool,
    /// The session's explicit USAGE grant applies (before namespace capping).
    pub usage_granted: bool,
    /// The session's explicit CREATE grant applies (before namespace capping).
    pub create_granted: bool,
    /// `WITH GRANT OPTION` on the session's explicit USAGE grant.
    pub usage_grant_option: bool,
    /// `WITH GRANT OPTION` on the session's explicit CREATE grant.
    pub create_grant_option: bool,
    /// Every explicit schema ACL row, for `nspacl` reflection.
    pub schema_grants: Vec<SchemaGrant>,
}

impl SchemaAccess {
    pub fn is_public(&self) -> bool {
        is_public_domain(&self.domain)
    }

    /// Schema DDL (drop/rename/owner/comment) requires ownership or domain
    /// admin rights; an explicit CREATE grant is not enough.
    pub fn can_ddl(&self) -> bool {
        self.owner || self.admin
    }

    /// Whether the session may delegate USAGE (owner/admin bypass included).
    pub fn can_grant_usage(&self) -> bool {
        self.can_ddl() || (self.usage_granted && self.usage_grant_option)
    }

    /// Whether the session may delegate CREATE (owner/admin bypass included).
    pub fn can_grant_create(&self) -> bool {
        self.can_ddl() || (self.create_granted && self.create_grant_option)
    }
}

/// One explicit schema ACL row, kept for catalog reflection (`nspacl`).
#[derive(Debug, Clone)]
pub struct SchemaGrant {
    pub grantee_domain: String,
    pub grantee_kind: AclGranteeKind,
    pub grantee: String,
    pub usage: bool,
    pub create_priv: bool,
    pub usage_grant_option: bool,
    pub create_grant_option: bool,
    pub granted_by: String,
    /// Whether this row applies to the user whose ACL view was loaded.
    pub applies: bool,
}

/// One atomic schema ACL mutation, applied by
/// [`MetaDataClient::apply_schema_acl_changes`].
#[derive(Debug, Clone)]
pub enum SchemaAclChange {
    /// Grant USAGE and/or CREATE (additive, like PostgreSQL).
    Grant {
        namespace: String,
        schema: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        usage: bool,
        create_priv: bool,
        usage_grant_option: bool,
        create_grant_option: bool,
        granted_by: String,
    },
    /// Revoke USAGE and/or CREATE. `grant_option_only` removes only the
    /// grant option(s). `cascade` also revokes grants the grantee issued.
    Revoke {
        namespace: String,
        schema: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        usage: bool,
        create_priv: bool,
        grant_option_only: bool,
        cascade: bool,
        /// The caller owns or administers the schema.
        privileged: bool,
        granted_by: String,
    },
}

/// One atomic database (namespace) ACL mutation. A LakeSoul namespace is a
/// PostgreSQL database, so `GRANT ... ON DATABASE` maps onto
/// `namespace_acl`: `CREATE`/`ALL` map to `rw`; `CONNECT`/`TEMPORARY` map to
/// `ro` (the same mapping `has_database_privilege` already reports).
#[derive(Debug, Clone)]
pub enum NamespaceAclChange {
    Grant {
        namespace: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        privilege: Privilege,
        granted_by: String,
    },
    Revoke {
        namespace: String,
        grantee_domain: String,
        grantee_kind: AclGranteeKind,
        grantee: String,
        scope: AclRevokeScope,
        granted_by: String,
    },
}

impl NamespaceAclChange {
    fn namespace(&self) -> &str {
        match self {
            Self::Grant { namespace, .. } | Self::Revoke { namespace, .. } => namespace,
        }
    }
}

impl SchemaAclChange {
    fn namespace(&self) -> &str {
        match self {
            Self::Grant { namespace, .. } | Self::Revoke { namespace, .. } => namespace,
        }
    }

    fn schema(&self) -> &str {
        match self {
            Self::Grant { schema, .. } | Self::Revoke { schema, .. } => schema,
        }
    }
}

/// One explicit table-level ACL row, kept for catalog reflection (`relacl`).
#[derive(Debug, Clone)]
pub struct TableGrant {
    pub grantee_domain: String,
    pub grantee_kind: AclGranteeKind,
    pub grantee: String,
    pub privilege: Privilege,
    pub select_grant_option: bool,
    pub write_grant_option: bool,
    pub granted_by: String,
    /// Whether this row applies to the user whose ACL view was loaded.
    pub applies: bool,
}

/// One explicit column-level ACL row, kept for catalog reflection (`attacl`).
#[derive(Debug, Clone)]
pub struct ColumnGrant {
    pub grantee_domain: String,
    pub grantee_kind: AclGranteeKind,
    pub grantee: String,
    pub column: String,
    pub privilege: ColumnPrivilegeKind,
    pub grant_option: bool,
    pub granted_by: String,
}

#[derive(Debug, Clone)]
pub struct TableAccess {
    pub table_id: String,
    pub namespace: String,
    /// PostgreSQL schema; `public` when the row predates `pg_schema`.
    pub schema: String,
    pub table: String,
    pub domain: String,
    pub creator: String,
    pub owner: bool,
    pub admin: bool,
    pub privilege: Privilege,
    /// `WITH GRANT OPTION` for the effective table-level SELECT grant.
    pub select_grant_option: bool,
    /// `WITH GRANT OPTION` for the effective table-level write grant.
    pub write_grant_option: bool,
    /// An IVM-internal table. Such a table is never a user-facing relation and
    /// direct file access must be refused even when its domain is public.
    pub internal: bool,
    pub rls_enabled: bool,
    pub rls_forced: bool,
    /// The effective user bypasses row-level security for this table: a
    /// global superuser/BYPASSRLS/`base_super_admin_role` identity, or a
    /// domain-scoped bypass for the table's domain.
    pub bypass_rls: bool,
    pub policies: Vec<RowPolicy>,
    /// The column grants this user holds. Empty when the table-level grant
    /// already covers every column of every command.
    pub columns: ColumnPrivileges,
    /// Every explicit table-level grant on this table, for `relacl`.
    pub table_grants: Vec<TableGrant>,
    /// Every explicit column-level grant on this table, for `attacl`.
    pub column_grants: Vec<ColumnGrant>,
}

impl TableAccess {
    pub fn is_public(&self) -> bool {
        is_public_domain(&self.domain)
    }

    pub fn can_ddl(&self) -> bool {
        self.owner || self.admin
    }

    /// Whether the user may grant `privilege` on the whole table.
    pub fn table_grantable(&self, privilege: Privilege) -> bool {
        match privilege {
            Privilege::None => false,
            Privilege::Read => self.privilege.can_read() && self.select_grant_option,
            Privilege::Write => self.privilege.can_write() && self.write_grant_option,
        }
    }

    /// Whether the user may grant `kind` on `column`.
    ///
    /// A table-level grant option covers the commands its privilege includes;
    /// an explicit column grant option covers only its own column and command.
    pub fn column_grantable(&self, column: &str, kind: ColumnPrivilegeKind) -> bool {
        let table_grantable = match kind {
            ColumnPrivilegeKind::Select => {
                self.privilege.can_read() && self.select_grant_option
            }
            ColumnPrivilegeKind::Insert | ColumnPrivilegeKind::Update => {
                self.privilege.can_write() && self.write_grant_option
            }
        };
        table_grantable || self.columns.allows_with_grant_option(column, kind)
    }

    /// Visible when the table-level grant or at least one column grant makes
    /// the table reachable. A write-only column grant still needs the relation
    /// to exist for `INSERT`. IVM-internal tables are never user relations.
    pub fn is_visible(&self) -> bool {
        !self.internal && (self.privilege != Privilege::None || !self.columns.is_empty())
    }

    /// Whether row policies apply to this user. The owner bypasses RLS unless
    /// the table is forced; a space admin is the superuser analogue and always
    /// bypasses.
    pub fn subject_to_rls(&self) -> bool {
        self.rls_enabled
            && !self.admin
            && !self.bypass_rls
            && (!self.owner || self.rls_forced)
    }

    /// Whether `column` is usable for `kind`. A table-level `rw` covers every
    /// column and command; a table-level `ro` covers SELECT.
    pub fn column_allowed(&self, column: &str, kind: ColumnPrivilegeKind) -> bool {
        if self.privilege.can_write() {
            return true;
        }
        if kind == ColumnPrivilegeKind::Select && self.privilege.can_read() {
            return true;
        }
        self.columns.allows(column, kind)
    }

    /// A scan with no column references (`count(*)`, `SELECT 1`) only needs
    /// some read access to the relation.
    pub fn can_select_any(&self) -> bool {
        self.privilege.can_read() || self.columns.any_select()
    }

    /// Whether direct file access would expose rows or columns this user may
    /// not read. The S3 proxy uses it to fail closed for restricted tables.
    pub fn restricted_for_direct_access(&self) -> bool {
        if self.internal {
            // IVM state and derived-step tables are not user relations. Their
            // files carry intermediate rows and aggregate state, so no direct
            // reader may bypass the SQL gateway for them.
            return true;
        }
        if self.subject_to_rls() {
            return true;
        }
        if self.privilege.can_read() {
            // A table-level read covers every column; only RLS could restrict
            // this user, and `subject_to_rls` already answered that.
            return false;
        }
        // Only column grants (or nothing at all) remain; a column-level grant
        // cannot be enforced at the file layer.
        true
    }
}

/// One PostgreSQL role, as stored in the metadata database's `pg_roles`.
#[derive(Debug, Clone)]
pub struct PgRoleInfo {
    pub oid: i32,
    pub name: String,
    pub superuser: bool,
    pub inherit: bool,
    pub create_role: bool,
    pub create_db: bool,
    pub can_login: bool,
    pub replication: bool,
    pub conn_limit: i32,
    pub valid_until: Option<DateTime<Utc>>,
    pub bypass_rls: bool,
    pub config: Vec<String>,
}

/// Login-relevant attributes of one PostgreSQL role.
///
/// `pg-wire` checks these for a user that also has a real PostgreSQL role;
/// JWT-only users have no entry and keep the directory-only check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRoleLoginState {
    pub can_login: bool,
    pub valid_until: Option<DateTime<Utc>>,
}

/// One direct PostgreSQL role membership (`pg_auth_members`).
#[derive(Debug, Clone)]
pub struct PgRoleMembership {
    pub oid: i32,
    pub role_id: i32,
    pub member_id: i32,
    pub grantor_id: i32,
    pub admin_option: bool,
}

impl NamespaceAccess {
    pub fn is_public(&self) -> bool {
        is_public_domain(&self.domain)
    }

    pub fn can_ddl(&self) -> bool {
        self.owner || self.admin
    }
}

fn is_public_domain(domain: &str) -> bool {
    matches!(domain, "public" | "lake-public")
}

/// Whether a table's persisted properties mark it as an IVM-internal table.
pub fn ivm_internal(properties: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(properties)
        .ok()
        .and_then(|properties| {
            properties
                .get("lakesoul.ivm.internal")
                .and_then(|value| value.as_str())
                .map(|value| value.eq_ignore_ascii_case("true"))
        })
        .unwrap_or(false)
}

/// SQL identifier subset accepted for domain/user names. PostgreSQL folds
/// unquoted names to lower case and truncates identifiers over 63 bytes; the
/// directory uses the same strings as role names, so reject anything that
/// would make the stored name differ from the role.
fn valid_acl_name(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}

/// A resolved view of one user's ACLs.
#[derive(Debug, Clone, Default)]
pub struct AclView {
    namespaces: HashMap<String, NamespaceAccess>,
    /// PostgreSQL-only schemas, keyed by namespace and lower-cased name.
    schemas: HashMap<(String, String), SchemaAccess>,
    /// PostgreSQL tables keyed by namespace, schema and lower-cased name.
    /// `public.t` and `marts.t` are distinct relations even though only the
    /// former has a `table_name_id` row.
    tables: HashMap<(String, String, String), TableAccess>,
    /// Domains in which this user is a space administrator. Kept separately
    /// from the per-object `admin` flags so federation objects can use the same
    /// rule even when the domain has no LakeSoul table or namespace.
    domain_admins: HashSet<String>,
}

/// The effective user's row-security bypass, resolved before the per-table
/// view is built.
#[derive(Debug, Clone, Default)]
struct UserBypass {
    /// `rolsuper`, `rolbypassrls`, or membership in `base_super_admin_role`.
    global: bool,
    /// Domains in which `domain_user.bypass_rls` is set.
    domains: HashSet<String>,
}

impl UserBypass {
    fn applies(&self, domain: &str) -> bool {
        self.global || self.domains.contains(domain)
    }
}

/// Resolve the RLS bypass that applies to `user` in `domains`.
///
/// The global attributes come from the real PostgreSQL role; the domain flag
/// is the LakeSoul directory's per-domain grant. The directory may be absent
/// in a legacy JWT-only deployment, in which case only global attributes
/// apply.
async fn load_user_bypass(
    connection: &PgConnection<'_>,
    user: &str,
    domains: &[String],
) -> Result<UserBypass> {
    const BASE_SUPER_ADMIN: &str = "base_super_admin_role";
    let global: bool = connection
        .query_opt(
            "select coalesce(r.rolsuper, false)
                    or coalesce(r.rolbypassrls, false)
                    or lakesoul_user_is_role($1, $2)
             from (select 1) one
             left join pg_roles r on r.rolname = $1",
            &[&user, &BASE_SUPER_ADMIN],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or(false);
    // A legacy JWT-only deployment may not have the directory, and a
    // pre-release 4.1 database may not have run the column migration yet.
    // Treat both as "no domain bypass" instead of failing every ACL load.
    let has_directory: bool = connection
        .query_one(
            "select exists (
                 select 1 from information_schema.columns
                 where table_schema = 'public'
                   and table_name = 'domain_user'
                   and column_name = 'bypass_rls'
             )",
            &[],
        )
        .await?
        .get(0);
    let mut bypass_domains = HashSet::new();
    if has_directory {
        for row in connection
            .query(
                "select domain from domain_user
                 where user_name = $1 and bypass_rls and domain = any($2)",
                &[&user, &domains],
            )
            .await?
        {
            bypass_domains.insert(row.get(0));
        }
    }
    Ok(UserBypass {
        global,
        domains: bypass_domains,
    })
}

impl AclView {
    /// Load namespaces, tables, grants and domain admins for one user.
    ///
    /// `domains` is the set of domains the user acts in. For a pg-wire client
    /// it is the token's group; for an S3 proxy sidecar the configured group.
    pub async fn load(
        client: &MetaDataClient,
        user: &str,
        domains: &[String],
    ) -> Result<Self> {
        let pooled = client.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let session_domains: HashSet<String> = domains.iter().cloned().collect();
        let user_bypass = load_user_bypass(&connection, user, domains).await?;

        let namespace_rows = connection
            .query(
                "select n.namespace, n.domain, coalesce(n.creator, ''),
                        exists (select 1 from domain_admin da
                                where da.domain = n.domain and da.user_name = $1),
                        (select na.privilege from namespace_acl na
                         where na.namespace = n.namespace
                           and ((na.grantee_kind = 'user'
                                 and na.grantee_domain = any($2)
                                 and na.grantee = $1)
                             or (na.grantee_kind = 'domain'
                                 and na.grantee_domain = n.domain
                                 and n.domain = any($2)))
                         order by case na.grantee_kind when 'user' then 0 else 1 end
                         limit 1)
                 from namespace n",
                &[&user, &domains],
            )
            .await?;

        let mut namespaces = HashMap::with_capacity(namespace_rows.len());
        for row in &namespace_rows {
            let namespace: String = row.get(0);
            let domain: String = row.get(1);
            let creator: String = row.get(2);
            let admin: bool = row.get(3);
            let acl = row
                .get::<_, Option<String>>(4)
                .map(|v| Privilege::parse(&v));
            let owner = !creator.is_empty() && creator == user;
            let same_domain = domains.iter().any(|candidate| candidate == &domain);
            let privilege = namespace_privilege(&domain, owner, admin, same_domain, acl);
            namespaces.insert(
                namespace.clone(),
                NamespaceAccess {
                    namespace,
                    domain,
                    creator,
                    owner,
                    admin,
                    privilege,
                },
            );
        }

        let admin_rows = connection
            .query(
                "select domain from domain_admin where user_name = $1",
                &[&user],
            )
            .await?;
        let domain_admins: HashSet<String> =
            admin_rows.iter().map(|row| row.get(0)).collect();

        let schema_rows = connection
            .query(
                "select s.schema_namespace, s.schema_name, coalesce(s.creator, ''),
                        s.domain
                 from pg.schemas s",
                &[],
            )
            .await?;
        // Explicit schema ACL rows, grouped by (namespace, schema). A
        // pre-migration database has no pg.schema_acl yet; treat that as
        // "no explicit rows" instead of failing every ACL load.
        let has_schema_acl: bool = connection
            .query_one(
                "select exists (
                     select 1 from information_schema.tables
                     where table_schema = 'pg' and table_name = 'schema_acl'
                 )",
                &[],
            )
            .await?
            .get(0);
        let mut schema_grant_map: HashMap<(String, String), Vec<SchemaGrant>> =
            HashMap::new();
        if has_schema_acl {
            let grant_rows = connection
                .query(
                    "select schema_namespace, schema_name, grantee_domain,
                            grantee_kind, grantee, usage, create_priv,
                            usage_grant_option, create_grant_option, granted_by,
                            (grantee_kind <> 'group'
                             or lakesoul_user_is_role($1, grantee))
                     from pg.schema_acl",
                    &[&user],
                )
                .await?;
            for row in &grant_rows {
                let namespace: String = row.get(0);
                let schema: String = row.get(1);
                let grantee_domain: String = row.get(2);
                let grantee_kind = AclGranteeKind::parse(&row.get::<_, String>(3));
                let grantee: String = row.get(4);
                schema_grant_map
                    .entry((namespace, schema.to_ascii_lowercase()))
                    .or_default()
                    .push(SchemaGrant {
                        grantee_domain,
                        grantee_kind,
                        grantee,
                        usage: row.get(5),
                        create_priv: row.get(6),
                        usage_grant_option: row.get(7),
                        create_grant_option: row.get(8),
                        granted_by: row.get(9),
                        applies: row.get(10),
                    });
            }
        }
        let mut schemas = HashMap::with_capacity(schema_rows.len());
        for row in &schema_rows {
            let namespace: String = row.get(0);
            let schema: String = row.get(1);
            let Some(namespace_access) = namespaces.get(&namespace) else {
                continue;
            };
            let stored_creator: String = row.get(2);
            let stored_domain: String = row.get(3);
            // A schema registered before ownership was recorded adopts the
            // namespace owner/domain, so an upgrade cannot silently make every
            // namespace writer its owner.
            let creator = if stored_creator.is_empty() {
                namespace_access.creator.clone()
            } else {
                stored_creator
            };
            let domain = if stored_domain.is_empty() {
                namespace_access.domain.clone()
            } else {
                stored_domain
            };
            let same_domain = domains.iter().any(|candidate| candidate == &domain);
            let owner = same_domain && !creator.is_empty() && creator == user;
            let admin = domain_admins.contains(&domain);
            let key = (namespace.clone(), schema.to_ascii_lowercase());
            let mut grants = schema_grant_map.remove(&key).unwrap_or_default();
            for grant in &mut grants {
                grant.applies = match grant.grantee_kind {
                    AclGranteeKind::User => {
                        grant.applies
                            && domains.iter().any(|d| d == &grant.grantee_domain)
                            && grant.grantee == user
                    }
                    AclGranteeKind::Domain => {
                        same_domain
                            && grant.grantee_domain == domain
                            && grant.grantee == "*"
                    }
                    AclGranteeKind::Group => grant.applies,
                };
            }
            let usage_granted = grants.iter().any(|grant| grant.applies && grant.usage);
            let create_granted = grants
                .iter()
                .any(|grant| grant.applies && grant.create_priv);
            let usage_grant_option = grants
                .iter()
                .any(|grant| grant.applies && grant.usage && grant.usage_grant_option);
            let create_grant_option = grants.iter().any(|grant| {
                grant.applies && grant.create_priv && grant.create_grant_option
            });
            // Public-domain schemas keep the namespace rules; explicit rows
            // there are catalog-visible only. Other schemas with rows switch
            // to explicit mode for non-owner/non-admin users.
            let explicit = !grants.is_empty() && !is_public_domain(&domain);
            let privileged = owner || admin;
            let can_use = if explicit && !privileged {
                namespace_access.privilege.can_read() && usage_granted
            } else {
                namespace_access.privilege.can_read()
            };
            let can_create = if is_public_domain(&domain) {
                namespace_access.privilege.can_write()
            } else if explicit {
                same_domain
                    && (privileged
                        || (create_granted && namespace_access.privilege.can_write()))
            } else {
                same_domain && privileged
            };
            schemas.insert(
                key,
                SchemaAccess {
                    namespace,
                    schema,
                    domain,
                    creator,
                    owner,
                    admin,
                    can_use,
                    can_create,
                    explicit,
                    usage_granted,
                    create_granted,
                    usage_grant_option,
                    create_grant_option,
                    schema_grants: grants,
                },
            );
        }

        let table_rows = connection
            .query(
                "select ti.table_id, ti.table_namespace, ti.table_name, ti.domain,
                        coalesce(ti.creator, ''),
                        exists (select 1 from domain_admin da
                                where da.domain = ti.domain and da.user_name = $1),
                        acl.privilege,
                        coalesce(ti.properties, '{}'::json)::text,
                        coalesce(nullif(ti.pg_schema, ''), 'public'),
                        coalesce(acl.select_grant_option, false),
                        coalesce(acl.write_grant_option, false)
                 from table_info ti
                 left join lateral (
                     select a.privilege, a.select_grant_option, a.write_grant_option
                     from table_acl a
                     where a.table_id = ti.table_id
                       and ((a.grantee_kind = 'user'
                             and a.grantee_domain = any($2)
                             and a.grantee = $1)
                         or (a.grantee_kind = 'domain'
                             and a.grantee_domain = ti.domain
                             and ti.domain = any($2))
                         or (a.grantee_kind = 'group'
                             and lakesoul_user_is_role($1, a.grantee)))
                     order by case a.grantee_kind
                              when 'user' then 0 when 'group' then 1 else 2 end
                     limit 1
                 ) acl on true",
                &[&user, &domains],
            )
            .await?;

        let mut tables = HashMap::with_capacity(table_rows.len());
        // The raw table-level grant and same-domain flag are kept aside so the
        // privilege can be recomputed after column grants load: a domain-level
        // column grant replaces the same-domain default `ro`.
        let mut raw_acls = HashMap::with_capacity(table_rows.len());
        for row in &table_rows {
            let table_id: String = row.get(0);
            let namespace: String = row.get(1);
            let table: String = row.get(2);
            let domain: String = row.get(3);
            let creator: String = row.get(4);
            let admin: bool = row.get(5);
            let acl = row
                .get::<_, Option<String>>(6)
                .map(|v| Privilege::parse(&v));
            let properties: String = row.get(7);
            let schema: String = row.get(8);
            let select_grant_option: bool = row.get(9);
            let write_grant_option: bool = row.get(10);
            let same_domain = domains.iter().any(|candidate| candidate == &domain);
            // Ownership and space-admin rights are identities in the object's
            // own domain. A token acting in another domain gets only an
            // explicit grant, never the creator/admin bypass.
            let owner = same_domain && !creator.is_empty() && creator == user;
            let admin = same_domain && admin;
            let privilege =
                table_privilege(&domain, owner, admin, same_domain, acl, true);
            raw_acls.insert(
                table_id.clone(),
                RawTableAcl {
                    privilege: acl,
                    select_grant_option,
                    write_grant_option,
                    same_domain,
                },
            );
            let bypass_rls = user_bypass.applies(&domain);
            tables.insert(
                (
                    namespace.clone(),
                    schema.to_ascii_lowercase(),
                    table.to_ascii_lowercase(),
                ),
                TableAccess {
                    table_id,
                    namespace,
                    schema,
                    table,
                    domain,
                    creator,
                    owner,
                    admin,
                    privilege,
                    select_grant_option,
                    write_grant_option,
                    internal: ivm_internal(&properties),
                    rls_enabled: false,
                    rls_forced: false,
                    bypass_rls,
                    policies: Vec::new(),
                    columns: ColumnPrivileges::default(),
                    table_grants: Vec::new(),
                    column_grants: Vec::new(),
                },
            );
        }

        let table_ids: Vec<String> = tables
            .values()
            .map(|table| table.table_id.clone())
            .collect();
        let table_domains: HashMap<String, String> = tables
            .values()
            .map(|table| (table.table_id.clone(), table.domain.clone()))
            .collect();
        let extras =
            load_table_extras(&connection, &table_ids, user, domains, &table_domains)
                .await?;
        for table in tables.values_mut() {
            if let Some(extra) = extras.get(&table.table_id) {
                table.rls_enabled = extra.rls_enabled;
                table.rls_forced = extra.rls_forced;
                table.policies = extra.policies.clone();
                table.columns = extra.columns.clone();
                table.table_grants = extra.table_grants.clone();
                table.column_grants = extra.column_grants.clone();
            }
            let raw = raw_acls
                .get(&table.table_id)
                .copied()
                .unwrap_or(RawTableAcl {
                    privilege: None,
                    select_grant_option: false,
                    write_grant_option: false,
                    same_domain: false,
                });
            table.privilege = table_privilege(
                &table.domain,
                table.owner,
                table.admin,
                raw.same_domain,
                raw.privilege,
                !table.columns.domain_explicit(),
            );
            (table.select_grant_option, table.write_grant_option) = table_grant_options(
                &table.domain,
                table.owner,
                table.admin,
                raw.same_domain,
                table.privilege,
                raw.select_grant_option,
                raw.write_grant_option,
            );
        }

        // A namespace outside the user's domains becomes visible read-only
        // when at least one table inside it is visible through an ACL or a
        // column grant. A same-domain namespace keeps its own privilege
        // (including an explicit `none`) as the upper bound.
        for (namespace, access) in namespaces.iter_mut() {
            if access.privilege != Privilege::None
                || session_domains.contains(&access.domain)
            {
                continue;
            }
            let has_visible_table =
                tables.iter().any(|((table_namespace, _, _), table)| {
                    table_namespace == namespace && table.is_visible()
                });
            if has_visible_table {
                access.privilege = Privilege::Read;
            }
        }

        Ok(Self {
            namespaces,
            schemas,
            tables,
            domain_admins,
        })
    }

    /// Whether this user is a space administrator in `domain`.
    pub fn is_domain_admin(&self, domain: &str) -> bool {
        self.domain_admins.contains(domain)
    }
}

/// The table-level grant row as loaded, before the effective privilege is
/// recomputed once column grants are known.
#[derive(Debug, Clone, Copy)]
struct RawTableAcl {
    privilege: Option<Privilege>,
    select_grant_option: bool,
    write_grant_option: bool,
    same_domain: bool,
}

/// RLS flags, policies, and the user's column grants for a set of tables.
#[derive(Debug, Clone, Default)]
struct TableExtras {
    rls_enabled: bool,
    rls_forced: bool,
    policies: Vec<RowPolicy>,
    columns: ColumnPrivileges,
    table_grants: Vec<TableGrant>,
    column_grants: Vec<ColumnGrant>,
}

async fn load_table_extras(
    connection: &tokio_postgres::Client,
    table_ids: &[String],
    user: &str,
    domains: &[String],
    table_domains: &HashMap<String, String>,
) -> Result<HashMap<String, TableExtras>> {
    let mut extras: HashMap<String, TableExtras> = table_ids
        .iter()
        .map(|table_id| (table_id.clone(), TableExtras::default()))
        .collect();
    if table_ids.is_empty() {
        return Ok(extras);
    }

    let rls_rows = connection
        .query(
            "select table_id, enabled, forced
             from table_rls
             where table_id = any($1)",
            &[&table_ids],
        )
        .await?;
    for row in &rls_rows {
        let table_id: String = row.get(0);
        if let Some(extra) = extras.get_mut(&table_id) {
            extra.rls_enabled = row.get(1);
            extra.rls_forced = row.get(2);
        }
    }

    let policy_rows = connection
        .query(
            "select table_id, policy_name, permissive, command, roles,
                    using_expr, check_expr
             from row_policy
             where table_id = any($1)
             order by table_id, policy_name",
            &[&table_ids],
        )
        .await?;
    for row in &policy_rows {
        let table_id: String = row.get(0);
        let Some(extra) = extras.get_mut(&table_id) else {
            continue;
        };
        let roles: Vec<String> = row.get(4);
        extra.policies.push(RowPolicy {
            table_id: table_id.clone(),
            name: row.get(1),
            permissive: row.get(2),
            command: PolicyCommand::parse(&row.get::<_, String>(3)),
            roles: roles.iter().map(|role| PolicyRole::parse(role)).collect(),
            using_expr: row.get(5),
            check_expr: row.get(6),
        });
    }

    let column_rows = connection
        .query(
            "select table_id, grantee_domain, grantee_kind, grantee,
                    column_name, privilege, grant_option
             from table_column_acl
             where table_id = any($1)
               and (grantee_kind in ('user', 'domain')
                    or (grantee_kind = 'group'
                        and lakesoul_user_is_role($2, table_column_acl.grantee)))",
            &[&table_ids, &user],
        )
        .await?;
    for row in &column_rows {
        let table_id: String = row.get(0);
        let Some(extra) = extras.get_mut(&table_id) else {
            continue;
        };
        let table_domain = table_domains
            .get(&table_id)
            .map(String::as_str)
            .unwrap_or("");
        let grantee_domain: String = row.get(1);
        let grantee_kind: String = row.get(2);
        let grantee: String = row.get(3);
        let column: String = row.get(4);
        let privilege: String = row.get(5);
        let grant_option: bool = row.get(6);
        let same_domain = domains.iter().any(|domain| domain == table_domain);
        let applies = match grantee_kind.as_str() {
            "user" => {
                domains.iter().any(|domain| domain == &grantee_domain) && grantee == user
            }
            "domain" => same_domain && grantee_domain == table_domain && grantee == "*",
            // The SQL above already filtered group rows to memberships of
            // `$2`; the role and the member are both global.
            "group" => true,
            _ => false,
        };
        if applies {
            extra.columns.grant(
                &column,
                ColumnPrivilegeKind::parse(&privilege),
                grantee_kind == "domain",
                grant_option,
            );
        }
    }

    let table_grant_rows = connection
        .query(
            "select table_id, grantee_domain, grantee_kind, grantee, privilege,
                    select_grant_option, write_grant_option, granted_by,
                    (grantee_kind <> 'group'
                     or lakesoul_user_is_role($2, grantee))
             from table_acl
             where table_id = any($1)
               and privilege <> 'none'",
            &[&table_ids, &user],
        )
        .await?;
    for row in &table_grant_rows {
        let table_id: String = row.get(0);
        let Some(extra) = extras.get_mut(&table_id) else {
            continue;
        };
        let table_domain = table_domains
            .get(&table_id)
            .map(String::as_str)
            .unwrap_or("");
        let grantee_domain: String = row.get(1);
        let grantee_kind = AclGranteeKind::parse(&row.get::<_, String>(2));
        let grantee: String = row.get(3);
        let same_domain = domains.iter().any(|domain| domain == table_domain);
        let applies = match grantee_kind {
            AclGranteeKind::User => {
                domains.iter().any(|domain| domain == &grantee_domain) && grantee == user
            }
            AclGranteeKind::Domain => {
                same_domain && grantee_domain == table_domain && grantee == "*"
            }
            AclGranteeKind::Group => row.get(8),
        };
        extra.table_grants.push(TableGrant {
            grantee_domain,
            grantee_kind,
            grantee,
            privilege: Privilege::parse(&row.get::<_, String>(4)),
            select_grant_option: row.get(5),
            write_grant_option: row.get(6),
            granted_by: row.get(7),
            applies,
        });
    }

    let column_grant_rows = connection
        .query(
            "select table_id, grantee_domain, grantee_kind, grantee,
                    column_name, privilege, grant_option, granted_by
             from table_column_acl
             where table_id = any($1)",
            &[&table_ids],
        )
        .await?;
    for row in &column_grant_rows {
        let table_id: String = row.get(0);
        let Some(extra) = extras.get_mut(&table_id) else {
            continue;
        };
        extra.column_grants.push(ColumnGrant {
            grantee_domain: row.get(1),
            grantee_kind: AclGranteeKind::parse(&row.get::<_, String>(2)),
            grantee: row.get(3),
            column: row.get(4),
            privilege: ColumnPrivilegeKind::parse(&row.get::<_, String>(5)),
            grant_option: row.get(6),
            granted_by: row.get(7),
        });
    }

    Ok(extras)
}

/// Whether an explicit schema ACL denies `user` USAGE on this schema,
/// for the live table lookups that bypass the cached `AclView`. Legacy
/// (no rows), public-domain schemas, and owner/admin identities never deny.
async fn explicit_schema_usage_denied(
    connection: &PgConnection<'_>,
    user: &str,
    domains: &[String],
    namespace: &str,
    schema: &str,
) -> Result<bool> {
    if schema.eq_ignore_ascii_case(PUBLIC_PG_SCHEMA) {
        return Ok(false);
    }
    let Some(row) = connection
        .query_opt(
            "select coalesce(creator, ''), domain
             from pg.schemas
             where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
            &[&namespace, &schema],
        )
        .await?
    else {
        return Ok(false);
    };
    let creator: String = row.get(0);
    let domain: String = row.get(1);
    if is_public_domain(&domain) {
        return Ok(false);
    }
    let same_domain = domains.iter().any(|candidate| candidate == &domain);
    let owner = same_domain && !creator.is_empty() && creator == user;
    let admin: bool = connection
        .query_opt(
            "select exists (select 1 from domain_admin
                           where domain = $1::TEXT and user_name = $2::TEXT)",
            &[&domain, &user],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or(false);
    if owner || admin {
        return Ok(false);
    }
    let has_rows: bool = connection
        .query_opt(
            "select exists (select 1 from pg.schema_acl
                            where schema_namespace = $1::TEXT
                              and schema_name = $2::TEXT)",
            &[&namespace, &schema],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or(false);
    if !has_rows {
        return Ok(false);
    }
    let usage: bool = connection
        .query_opt(
            "select exists (
                 select 1 from pg.schema_acl a
                 where a.schema_namespace = $1::TEXT
                   and a.schema_name = $2::TEXT
                   and a.usage
                   and ((a.grantee_kind = 'user'
                         and a.grantee_domain = any($4)
                         and a.grantee = $3)
                        or (a.grantee_kind = 'domain'
                            and a.grantee_domain = $5::TEXT
                            and $5::TEXT = any($4)
                            and a.grantee = '*')
                        or (a.grantee_kind = 'group'
                            and lakesoul_user_is_role($3, a.grantee)))
             )",
            &[&namespace, &schema, &user, &domains, &domain],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or(false);
    Ok(!usage)
}

impl AclView {
    /// Resolve one table live, bypassing the cached view. Used when a table
    /// created by another engine is not in the view yet.
    pub async fn load_table(
        client: &MetaDataClient,
        user: &str,
        domains: &[String],
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableAccess>> {
        let pooled = client.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let row = connection
            .query_opt(
                "select ti.table_id, ti.table_namespace, ti.table_name, ti.domain,
                        coalesce(ti.creator, ''),
                        exists (select 1 from domain_admin da
                                where da.domain = ti.domain and da.user_name = $1),
                        acl.privilege,
                        coalesce(ti.properties, '{}'::json)::text,
                        coalesce(nullif(ti.pg_schema, ''), 'public'),
                        coalesce(acl.select_grant_option, false),
                        coalesce(acl.write_grant_option, false)
                 from table_info ti
                 left join lateral (
                     select a.privilege, a.select_grant_option, a.write_grant_option
                     from table_acl a
                     where a.table_id = ti.table_id
                       and ((a.grantee_kind = 'user'
                             and a.grantee_domain = any($3)
                             and a.grantee = $1)
                         or (a.grantee_kind = 'domain'
                             and a.grantee_domain = ti.domain
                             and ti.domain = any($3))
                         or (a.grantee_kind = 'group'
                             and lakesoul_user_is_role($1, a.grantee)))
                     order by case a.grantee_kind
                              when 'user' then 0 when 'group' then 1 else 2 end
                     limit 1
                 ) acl on true
                 where ti.table_namespace = $2::TEXT
                   and lower(coalesce(nullif(ti.pg_schema, ''), 'public'))
                       = lower($4::TEXT)
                   and lower(ti.table_name) = lower($5::TEXT)",
                &[&user, &namespace, &domains, &schema, &table],
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let user_bypass = load_user_bypass(&connection, user, domains).await?;
        let table_id: String = row.get(0);
        let namespace: String = row.get(1);
        let table: String = row.get(2);
        let domain: String = row.get(3);
        let creator: String = row.get(4);
        let admin: bool = row.get(5);
        let acl = row
            .get::<_, Option<String>>(6)
            .map(|v| Privilege::parse(&v));
        let properties: String = row.get(7);
        let schema: String = row.get(8);
        let select_grant_option: bool = row.get(9);
        let write_grant_option: bool = row.get(10);
        let same_domain = domains.iter().any(|candidate| candidate == &domain);
        let owner = same_domain && !creator.is_empty() && creator == user;
        let admin = same_domain && admin;
        let privilege = table_privilege(&domain, owner, admin, same_domain, acl, true);
        let (select_grant_option, write_grant_option) = table_grant_options(
            &domain,
            owner,
            admin,
            same_domain,
            privilege,
            select_grant_option,
            write_grant_option,
        );
        let bypass_rls = user_bypass.applies(&domain);
        let mut access = TableAccess {
            table_id,
            namespace,
            schema,
            table,
            domain,
            creator,
            owner,
            admin,
            privilege,
            select_grant_option,
            write_grant_option,
            internal: ivm_internal(&properties),
            rls_enabled: false,
            rls_forced: false,
            bypass_rls,
            policies: Vec::new(),
            columns: ColumnPrivileges::default(),
            table_grants: Vec::new(),
            column_grants: Vec::new(),
        };
        let table_domains =
            HashMap::from([(access.table_id.clone(), access.domain.clone())]);
        let extras = load_table_extras(
            &connection,
            &[access.table_id.clone()],
            user,
            domains,
            &table_domains,
        )
        .await?;
        if let Some(extra) = extras.get(&access.table_id) {
            access.rls_enabled = extra.rls_enabled;
            access.rls_forced = extra.rls_forced;
            access.policies = extra.policies.clone();
            access.columns = extra.columns.clone();
            access.table_grants = extra.table_grants.clone();
            access.column_grants = extra.column_grants.clone();
        }
        access.privilege = table_privilege(
            &access.domain,
            access.owner,
            access.admin,
            same_domain,
            acl,
            !access.columns.domain_explicit(),
        );
        (access.select_grant_option, access.write_grant_option) = table_grant_options(
            &access.domain,
            access.owner,
            access.admin,
            same_domain,
            access.privilege,
            select_grant_option,
            write_grant_option,
        );
        if explicit_schema_usage_denied(
            &connection,
            user,
            domains,
            &access.namespace.clone(),
            &access.schema.clone(),
        )
        .await?
        {
            access.privilege = Privilege::None;
            access.select_grant_option = false;
            access.write_grant_option = false;
            access.columns = ColumnPrivileges::default();
        }
        Ok(Some(access))
    }

    /// Resolve one table by path live, bypassing the cached view.
    pub async fn load_table_by_path(
        client: &MetaDataClient,
        user: &str,
        domains: &[String],
        path: &str,
    ) -> Result<Option<TableAccess>> {
        let pooled = client.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let row = connection
            .query_opt(
                "select ti.table_id, ti.table_namespace, ti.table_name, ti.domain,
                        coalesce(ti.creator, ''),
                        exists (select 1 from domain_admin da
                                where da.domain = ti.domain and da.user_name = $1),
                        acl.privilege,
                        coalesce(ti.properties, '{}'::json)::text,
                        coalesce(nullif(ti.pg_schema, ''), 'public'),
                        coalesce(acl.select_grant_option, false),
                        coalesce(acl.write_grant_option, false)
                 from table_path_id p
                 join table_info ti on ti.table_id = p.table_id
                 left join lateral (
                     select a.privilege, a.select_grant_option, a.write_grant_option
                     from table_acl a
                     where a.table_id = ti.table_id
                       and ((a.grantee_kind = 'user'
                             and a.grantee_domain = any($3)
                             and a.grantee = $1)
                         or (a.grantee_kind = 'domain'
                             and a.grantee_domain = ti.domain
                             and ti.domain = any($3))
                         or (a.grantee_kind = 'group'
                             and lakesoul_user_is_role($1, a.grantee)))
                     order by case a.grantee_kind
                              when 'user' then 0 when 'group' then 1 else 2 end
                     limit 1
                 ) acl on true
                 where p.table_path = $2::TEXT",
                &[&user, &path, &domains],
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let user_bypass = load_user_bypass(&connection, user, domains).await?;
        let table_id: String = row.get(0);
        let namespace: String = row.get(1);
        let table: String = row.get(2);
        let domain: String = row.get(3);
        let creator: String = row.get(4);
        let admin: bool = row.get(5);
        let acl = row
            .get::<_, Option<String>>(6)
            .map(|v| Privilege::parse(&v));
        let properties: String = row.get(7);
        let schema: String = row.get(8);
        let select_grant_option: bool = row.get(9);
        let write_grant_option: bool = row.get(10);
        let same_domain = domains.iter().any(|candidate| candidate == &domain);
        let owner = same_domain && !creator.is_empty() && creator == user;
        let admin = same_domain && admin;
        let privilege = table_privilege(&domain, owner, admin, same_domain, acl, true);
        let (select_grant_option, write_grant_option) = table_grant_options(
            &domain,
            owner,
            admin,
            same_domain,
            privilege,
            select_grant_option,
            write_grant_option,
        );
        let bypass_rls = user_bypass.applies(&domain);
        let mut access = TableAccess {
            table_id,
            namespace,
            schema,
            table,
            domain,
            creator,
            owner,
            admin,
            privilege,
            select_grant_option,
            write_grant_option,
            internal: ivm_internal(&properties),
            rls_enabled: false,
            rls_forced: false,
            bypass_rls,
            policies: Vec::new(),
            columns: ColumnPrivileges::default(),
            table_grants: Vec::new(),
            column_grants: Vec::new(),
        };
        let table_domains =
            HashMap::from([(access.table_id.clone(), access.domain.clone())]);
        let extras = load_table_extras(
            &connection,
            &[access.table_id.clone()],
            user,
            domains,
            &table_domains,
        )
        .await?;
        if let Some(extra) = extras.get(&access.table_id) {
            access.rls_enabled = extra.rls_enabled;
            access.rls_forced = extra.rls_forced;
            access.policies = extra.policies.clone();
            access.columns = extra.columns.clone();
            access.table_grants = extra.table_grants.clone();
            access.column_grants = extra.column_grants.clone();
        }
        access.privilege = table_privilege(
            &access.domain,
            access.owner,
            access.admin,
            same_domain,
            acl,
            !access.columns.domain_explicit(),
        );
        (access.select_grant_option, access.write_grant_option) = table_grant_options(
            &access.domain,
            access.owner,
            access.admin,
            same_domain,
            access.privilege,
            select_grant_option,
            write_grant_option,
        );
        if explicit_schema_usage_denied(
            &connection,
            user,
            domains,
            &access.namespace.clone(),
            &access.schema.clone(),
        )
        .await?
        {
            access.privilege = Privilege::None;
            access.select_grant_option = false;
            access.write_grant_option = false;
            access.columns = ColumnPrivileges::default();
        }
        Ok(Some(access))
    }

    pub fn namespace_access(&self, namespace: &str) -> Option<&NamespaceAccess> {
        self.namespaces.get(namespace)
    }

    pub fn namespace_privilege(&self, namespace: &str) -> Privilege {
        self.namespaces
            .get(namespace)
            .map(|access| access.privilege)
            .unwrap_or(Privilege::None)
    }

    /// Effective ownership/access of one PostgreSQL schema.
    ///
    /// `public` has no `pg.schemas` row; it inherits the namespace owner and
    /// write privilege. A custom schema's `can_use` follows the current
    /// namespace privilege (a cross-domain table grant can make an otherwise
    /// invisible namespace readable after the schema map was built).
    pub fn schema_access(&self, namespace: &str, schema: &str) -> Option<SchemaAccess> {
        let namespace_access = self.namespaces.get(namespace)?;
        if schema.eq_ignore_ascii_case(PUBLIC_PG_SCHEMA) {
            return Some(SchemaAccess {
                namespace: namespace.to_string(),
                schema: PUBLIC_PG_SCHEMA.to_string(),
                domain: namespace_access.domain.clone(),
                creator: namespace_access.creator.clone(),
                owner: namespace_access.owner,
                admin: namespace_access.admin,
                can_use: namespace_access.privilege.can_read(),
                can_create: namespace_access.privilege.can_write(),
                explicit: false,
                usage_granted: false,
                create_granted: false,
                usage_grant_option: false,
                create_grant_option: false,
                schema_grants: Vec::new(),
            });
        }
        let mut access = self
            .schemas
            .get(&(namespace.to_string(), schema.to_ascii_lowercase()))?
            .clone();
        // Recompute USAGE against the current namespace privilege: in
        // explicit mode a non-privileged user also needs an explicit grant.
        access.can_use = if access.explicit && !access.can_ddl() {
            namespace_access.privilege.can_read() && access.usage_granted
        } else {
            namespace_access.privilege.can_read()
        };
        Some(access)
    }

    pub fn table_access_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> Option<&TableAccess> {
        self.tables.get(&(
            namespace.to_string(),
            schema.to_ascii_lowercase(),
            table.to_ascii_lowercase(),
        ))
    }

    /// Public-schema lookup kept for S3 paths and callers that predate custom
    /// PostgreSQL schemas.
    pub fn table_access(&self, namespace: &str, table: &str) -> Option<&TableAccess> {
        self.table_access_in_schema(namespace, PUBLIC_PG_SCHEMA, table)
    }

    pub fn table_privilege_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> Privilege {
        self.table_access_in_schema(namespace, schema, table)
            .map(|access| access.privilege)
            .unwrap_or(Privilege::None)
    }

    pub fn table_privilege(&self, namespace: &str, table: &str) -> Privilege {
        self.table_privilege_in_schema(namespace, PUBLIC_PG_SCHEMA, table)
    }

    /// The privilege a statement actually gets: the namespace is an upper
    /// bound, so a read-only namespace also makes its tables read-only.
    pub fn effective_table_privilege_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> Privilege {
        self.namespace_privilege(namespace)
            .min(self.table_privilege_in_schema(namespace, schema, table))
    }

    pub fn effective_table_privilege(&self, namespace: &str, table: &str) -> Privilege {
        self.effective_table_privilege_in_schema(namespace, PUBLIC_PG_SCHEMA, table)
    }

    pub fn effective_table_access_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> Option<TableAccess> {
        let mut access = self
            .table_access_in_schema(namespace, schema, table)?
            .clone();
        let namespace_privilege = self.namespace_privilege(namespace);
        access.privilege = namespace_privilege.min(access.privilege);
        if !namespace_privilege.can_write() {
            access.write_grant_option = false;
            access.columns.retain_select();
        }
        if !namespace_privilege.can_read() {
            access.select_grant_option = false;
        }
        // Schema USAGE is a further upper bound: without it the table is not
        // reachable through this schema at all.
        if let Some(schema_access) = self.schema_access(namespace, schema)
            && !schema_access.can_use
        {
            access.privilege = Privilege::None;
            access.select_grant_option = false;
            access.write_grant_option = false;
            access.columns = ColumnPrivileges::default();
        }
        Some(access)
    }

    pub fn effective_table_access(
        &self,
        namespace: &str,
        table: &str,
    ) -> Option<TableAccess> {
        self.effective_table_access_in_schema(namespace, PUBLIC_PG_SCHEMA, table)
    }

    pub fn table_is_visible_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> bool {
        if !self.namespace_privilege(namespace).can_read() {
            return false;
        }
        if let Some(schema_access) = self.schema_access(namespace, schema)
            && !schema_access.can_use
        {
            return false;
        }
        self.table_access_in_schema(namespace, schema, table)
            .is_some_and(TableAccess::is_visible)
    }

    pub fn table_is_visible(&self, namespace: &str, table: &str) -> bool {
        self.table_is_visible_in_schema(namespace, PUBLIC_PG_SCHEMA, table)
    }

    pub fn visible_namespaces(&self) -> BTreeSet<String> {
        self.namespaces
            .iter()
            .filter(|(_, access)| access.privilege.can_read())
            .map(|(namespace, _)| namespace.clone())
            .collect()
    }

    pub fn table_names_in_schema(&self, namespace: &str, schema: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .tables
            .iter()
            .filter(|((table_namespace, table_schema, _), access)| {
                table_namespace == namespace
                    && table_schema.eq_ignore_ascii_case(schema)
                    && self.table_is_visible_in_schema(namespace, schema, &access.table)
            })
            .map(|(_, access)| access.table.clone())
            .collect();
        names.sort();
        names
    }

    pub fn table_names(&self, namespace: &str) -> Vec<String> {
        self.table_names_in_schema(namespace, PUBLIC_PG_SCHEMA)
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableAccess> {
        self.tables.values()
    }

    /// A deterministic fingerprint of every namespace and table privilege in
    /// this view. The pg-wire server uses it to notice that a background ACL
    /// refresh changed what the connection may see, so plans prepared under
    /// the old view are replanned before they execute.
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        let mut namespaces: Vec<&NamespaceAccess> = self
            .namespaces
            .values()
            .filter(|access| access.privilege.can_read())
            .collect();
        namespaces.sort_by(|left, right| left.namespace.cmp(&right.namespace));
        for access in namespaces {
            access.namespace.hash(&mut hasher);
            access.domain.hash(&mut hasher);
            access.creator.hash(&mut hasher);
            access.owner.hash(&mut hasher);
            access.admin.hash(&mut hasher);
            access.privilege.as_str().hash(&mut hasher);
        }

        // Only visible tables affect a plan. An invisible table is invisible
        // whether or not it exists, so a table created in another tenant does
        // not force this connection to replan.
        let mut tables: Vec<&TableAccess> = self
            .tables
            .values()
            .filter(|access| access.is_visible())
            .collect();
        tables.sort_by(|left, right| {
            (
                left.namespace.as_str(),
                left.schema.as_str(),
                left.table.as_str(),
            )
                .cmp(&(
                    right.namespace.as_str(),
                    right.schema.as_str(),
                    right.table.as_str(),
                ))
        });
        for access in tables {
            access.table_id.hash(&mut hasher);
            access.namespace.hash(&mut hasher);
            access.schema.hash(&mut hasher);
            access.table.hash(&mut hasher);
            access.domain.hash(&mut hasher);
            access.creator.hash(&mut hasher);
            access.owner.hash(&mut hasher);
            access.admin.hash(&mut hasher);
            access.privilege.as_str().hash(&mut hasher);
            access.select_grant_option.hash(&mut hasher);
            access.write_grant_option.hash(&mut hasher);
            access.rls_enabled.hash(&mut hasher);
            access.rls_forced.hash(&mut hasher);
            access.bypass_rls.hash(&mut hasher);
            access.columns.domain_explicit().hash(&mut hasher);
            let mut policies: Vec<&RowPolicy> = access.policies.iter().collect();
            policies.sort_by(|left, right| left.name.cmp(&right.name));
            for policy in policies {
                policy.name.hash(&mut hasher);
                policy.permissive.hash(&mut hasher);
                policy.command.as_str().hash(&mut hasher);
                for role in &policy.roles {
                    role.as_str().hash(&mut hasher);
                }
                policy.using_expr.hash(&mut hasher);
                policy.check_expr.hash(&mut hasher);
            }
            let mut columns: Vec<(&String, &ColumnPrivilegeSet)> =
                access.columns.entries().collect();
            columns.sort_by(|left, right| left.0.cmp(right.0));
            for (column, set) in columns {
                column.hash(&mut hasher);
                set.select.hash(&mut hasher);
                set.insert.hash(&mut hasher);
                set.update.hash(&mut hasher);
                set.select_grant_option.hash(&mut hasher);
                set.insert_grant_option.hash(&mut hasher);
                set.update_grant_option.hash(&mut hasher);
            }
        }
        let mut admins: Vec<&String> = self.domain_admins.iter().collect();
        admins.sort();
        for domain in admins {
            domain.hash(&mut hasher);
        }
        hasher.finish()
    }
}

fn table_privilege(
    domain: &str,
    owner: bool,
    admin: bool,
    same_domain: bool,
    acl: Option<Privilege>,
    default_read: bool,
) -> Privilege {
    if is_public_domain(domain) {
        return Privilege::Write;
    }
    // Ownership and space-admin rights are identities in the object's domain.
    // They must not be used from a session acting in another domain; a
    // cross-domain session gets only what an explicit ACL grants it.
    if same_domain && (owner || admin) {
        return Privilege::Write;
    }
    match acl {
        Some(Privilege::None) => Privilege::None,
        Some(Privilege::Read) => Privilege::Read,
        // A cross-domain rw grant is rejected by the management API; if a
        // legacy row exists, only its read part is honoured.
        Some(Privilege::Write) => {
            if same_domain {
                Privilege::Write
            } else {
                Privilege::Read
            }
        }
        None => {
            if same_domain && default_read {
                Privilege::Read
            } else {
                Privilege::None
            }
        }
    }
}

/// The table-level grant options that survive the effective privilege.
///
/// `public`, the owner and a space administrator hold every privilege with
/// grant option. An explicit grant only carries the options stored on its row,
/// and a write grant clamped to read by a read-only namespace keeps only its
/// SELECT option.
fn table_grant_options(
    domain: &str,
    owner: bool,
    admin: bool,
    same_domain: bool,
    privilege: Privilege,
    select_grant_option: bool,
    write_grant_option: bool,
) -> (bool, bool) {
    if is_public_domain(domain) || (same_domain && (owner || admin)) {
        return (true, true);
    }
    (
        select_grant_option && privilege.can_read(),
        write_grant_option && privilege.can_write(),
    )
}

fn namespace_privilege(
    domain: &str,
    owner: bool,
    admin: bool,
    same_domain: bool,
    acl: Option<Privilege>,
) -> Privilege {
    if is_public_domain(domain) {
        return Privilege::Write;
    }
    // Namespace ACLs are a same-domain refinement. A cross-domain namespace is
    // invisible until a table grant makes it visible (handled by the caller),
    // and a cross-domain session cannot use owner/admin rights.
    if !same_domain {
        return Privilege::None;
    }
    if owner || admin {
        return Privilege::Write;
    }
    match acl {
        Some(Privilege::None) => Privilege::None,
        Some(Privilege::Read) => Privilege::Read,
        Some(Privilege::Write) | None => Privilege::Write,
    }
}

impl MetaDataClient {
    /// Login attributes of the PostgreSQL role named `user`, if it exists.
    ///
    /// The pg-wire directory check runs first; this looks at the real role
    /// attributes so `NOLOGIN` and `VALID UNTIL` also stop a JWT connection.
    pub async fn pg_role_login_state(
        &self,
        user: &str,
    ) -> Result<Option<PgRoleLoginState>> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RO).await?;
        let row = connection
            .query_opt(
                "select rolcanlogin, rolvaliduntil
                 from pg_roles
                 where rolname = $1::TEXT",
                &[&user],
            )
            .await?;
        Ok(row.map(|row| PgRoleLoginState {
            can_login: row.get(0),
            valid_until: row.get(1),
        }))
    }

    /// Load the ACL view for one user.
    /// Load the PostgreSQL role directory and its direct membership edges.
    ///
    /// The pg-wire catalog exposes these rows as `pg_roles` and
    /// `pg_auth_members`; role grants and, later, `SET ROLE` read the same
    /// graph. The query deliberately selects only the columns present since
    /// PostgreSQL 14 (`inherit_option`/`set_option` are newer).
    pub async fn load_pg_role_catalog(
        &self,
    ) -> Result<(Vec<PgRoleInfo>, Vec<PgRoleMembership>)> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RO).await?;
        let role_rows = connection
            .query(
                "select oid::int4, rolname, rolsuper, rolinherit, rolcreaterole,
                        rolcreatedb, rolcanlogin, rolreplication, rolconnlimit,
                        rolvaliduntil, rolbypassrls, rolconfig
                 from pg_roles
                 order by rolname",
                &[],
            )
            .await?;
        let roles = role_rows
            .into_iter()
            .map(|row| PgRoleInfo {
                oid: row.get(0),
                name: row.get(1),
                superuser: row.get(2),
                inherit: row.get(3),
                create_role: row.get(4),
                create_db: row.get(5),
                can_login: row.get(6),
                replication: row.get(7),
                conn_limit: row.get(8),
                valid_until: row.get(9),
                bypass_rls: row.get(10),
                config: row.get::<_, Option<Vec<String>>>(11).unwrap_or_default(),
            })
            .collect();
        let membership_rows = connection
            .query(
                "select oid::int4, roleid::int4, member::int4, grantor::int4,
                        admin_option
                 from pg_auth_members
                 order by roleid, member",
                &[],
            )
            .await?;
        let memberships = membership_rows
            .into_iter()
            .map(|row| PgRoleMembership {
                oid: row.get(0),
                role_id: row.get(1),
                member_id: row.get(2),
                grantor_id: row.get(3),
                admin_option: row.get(4),
            })
            .collect();
        Ok((roles, memberships))
    }

    /// Grant one PostgreSQL role membership. Authorization happens in the
    /// pg-wire hook; this runs the real `GRANT` so direct metadata clients and
    /// `pg_auth_members` see the same edge.
    pub async fn grant_pg_role(
        &self,
        role: &str,
        member: &str,
        admin_option: bool,
    ) -> Result<()> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let role: String = connection
            .query_one("select quote_ident($1::TEXT)", &[&role])
            .await?
            .get(0);
        let member: String = connection
            .query_one("select quote_ident($1::TEXT)", &[&member])
            .await?
            .get(0);
        let suffix = if admin_option {
            " with admin option"
        } else {
            ""
        };
        connection
            .execute(&format!("grant {role} to {member}{suffix}"), &[])
            .await?;
        Ok(())
    }

    /// Revoke one PostgreSQL role membership. `granted_by` is accepted by the
    /// pg-wire hook for audit/error context but PostgreSQL records the current
    /// role as grantor.
    pub async fn revoke_pg_role(&self, role: &str, member: &str) -> Result<()> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let role: String = connection
            .query_one("select quote_ident($1::TEXT)", &[&role])
            .await?
            .get(0);
        let member: String = connection
            .query_one("select quote_ident($1::TEXT)", &[&member])
            .await?
            .get(0);
        connection
            .execute(&format!("revoke {role} from {member}"), &[])
            .await?;
        Ok(())
    }

    pub async fn load_acl_view(&self, user: &str, domains: &[String]) -> Result<AclView> {
        AclView::load(self, user, domains).await
    }

    pub async fn is_domain_admin(&self, domain: &str, user: &str) -> Result<bool> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let row = connection
            .query_one(
                "select exists (select 1 from domain_admin
                                where domain = $1::TEXT and user_name = $2::TEXT)",
                &[&domain, &user],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Whether the pg-wire user directory is installed in this metadata
    /// database. A legacy JWT-only deployment may not have it yet.
    pub async fn has_user_directory(&self) -> Result<bool> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        Ok(connection
            .query_one("select to_regclass('public.domain_user') is not null", &[])
            .await?
            .get(0))
    }

    /// Whether `user` is an enabled member of `domain` in the pg-wire user
    /// directory. The token issuer and the `--rbac` connection handshake use
    /// this to reject tokens for users that no domain administrator created.
    pub async fn is_domain_user(&self, domain: &str, user: &str) -> Result<bool> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let row = connection
            .query_one(
                "select exists (
                     select 1 from domain_user
                     where domain = $1::TEXT and user_name = $2::TEXT
                       and not disabled
                 )",
                &[&domain, &user],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Change one user's domain-scoped attributes in one update.
    ///
    /// `disabled` is the `NOLOGIN` switch; `bypass_rls` is the domain-scoped
    /// row-security bypass. The bypass grant records who changed it and when.
    /// It deliberately does not change the global PostgreSQL role: the same
    /// user may belong to other domains, and their role still owns tables and
    /// grants. New connections and token checks stop using the row within the
    /// five-second directory cache.
    pub async fn set_domain_user_attributes(
        &self,
        domain: &str,
        user: &str,
        disabled: Option<bool>,
        bypass_rls: Option<bool>,
        changed_by: &str,
    ) -> Result<()> {
        // The update is parameterized; unlike CREATE USER this does not build
        // SQL from the names, so JWT identities with hyphens or other
        // non-identifier characters are accepted.
        if domain.is_empty()
            || user.is_empty()
            || domain.contains('\0')
            || user.contains('\0')
        {
            return Err(LakeSoulMetaDataError::PermissionDenied(
                "domain and user names must not be empty".to_string(),
            ));
        }
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let updated = connection
            .execute(
                "update domain_user
                    set disabled = coalesce($3::BOOLEAN, disabled),
                        bypass_rls = coalesce($4::BOOLEAN, bypass_rls),
                        bypass_rls_by = case
                            when $4::BOOLEAN is null then bypass_rls_by
                            else $5::TEXT
                        end,
                        bypass_rls_at = case
                            when $4::BOOLEAN is null then bypass_rls_at
                            else now()
                        end
                  where domain = $1::TEXT and user_name = $2::TEXT",
                &[&domain, &user, &disabled, &bypass_rls, &changed_by],
            )
            .await?;
        if updated == 0 {
            return Err(LakeSoulMetaDataError::NotFound(format!(
                "user {user:?} is not a member of domain {domain:?}"
            )));
        }
        Ok(())
    }

    /// Enable or disable one user's membership in a domain.
    pub async fn set_domain_user_disabled(
        &self,
        domain: &str,
        user: &str,
        disabled: bool,
    ) -> Result<()> {
        self.set_domain_user_attributes(domain, user, Some(disabled), None, "")
            .await
    }

    /// Create a PostgreSQL login role and its LakeSoul directory entry.
    ///
    /// The role is always a member of `<domain>` and `<domain>_users`; this is
    /// the same role shape `script/meta_rbac_add_user.sql` creates. The
    /// directory rows and the role/grants are written in one transaction, so a
    /// failed grant cannot leave a half-created user.
    ///
    /// Returns `Ok(true)` when the role was created, `Ok(false)` when an
    /// existing LakeSoul-managed role only gained this domain membership.
    pub async fn create_domain_user(
        &self,
        domain: &str,
        user: &str,
        password: &str,
        if_not_exists: bool,
        created_by: &str,
    ) -> Result<bool> {
        if !valid_acl_name(domain) || !valid_acl_name(user) {
            return Err(LakeSoulMetaDataError::PermissionDenied(
                "domain and user names must be valid SQL identifiers".to_string(),
            ));
        }
        if user == domain
            || user.starts_with("base_")
            || user.starts_with("pg_")
            || user == "postgres"
            || user.ends_with("_admins")
            || user.ends_with("_users")
        {
            return Err(LakeSoulMetaDataError::PermissionDenied(format!(
                "user name {user:?} is reserved"
            )));
        }
        if password.is_empty() {
            return Err(LakeSoulMetaDataError::PermissionDenied(
                "CREATE USER requires a non-empty PASSWORD".to_string(),
            ));
        }

        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let mut connection = locked.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;

        let domain_exists: bool = transaction
            .query_one(
                "select exists (select 1 from domain where domain = $1::TEXT)",
                &[&domain],
            )
            .await?
            .get(0);
        if !domain_exists {
            transaction.rollback().await?;
            return Err(LakeSoulMetaDataError::NotFound(format!(
                "domain {domain:?} is not initialized"
            )));
        }

        for role in [domain, &format!("{domain}_users")] {
            let exists: bool = transaction
                .query_one("select to_regrole($1::TEXT) is not null", &[&role])
                .await?
                .get(0);
            if !exists {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "domain role {role:?} is missing; create the domain first"
                )));
            }
        }

        let managed: bool = transaction
            .query_one(
                "select exists (select 1 from lakesoul_user where user_name = $1::TEXT)",
                &[&user],
            )
            .await?
            .get(0);
        let role_row = transaction
            .query_opt(
                "select rolsuper, rolcreaterole, rolbypassrls, rolcanlogin
                 from pg_roles where rolname = $1::TEXT",
                &[&user],
            )
            .await?;

        let created = match (role_row, managed) {
            (Some(row), true) => {
                let superuser: bool = row.get(0);
                let create_role: bool = row.get(1);
                let bypass_rls: bool = row.get(2);
                if superuser || create_role || bypass_rls {
                    transaction.rollback().await?;
                    return Err(LakeSoulMetaDataError::PermissionDenied(format!(
                        "role {user:?} has elevated PostgreSQL attributes"
                    )));
                }
                if !if_not_exists {
                    transaction.rollback().await?;
                    return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                        "role {user:?} already exists"
                    )));
                }
                false
            }
            (Some(_), false) => {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                    "role {user:?} already exists but is not managed by LakeSoul"
                )));
            }
            (None, true) => {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                    "user {user:?} exists but its PostgreSQL role is missing"
                )));
            }
            (None, false) => {
                let quoted_user: String = transaction
                    .query_one("select quote_ident($1::TEXT)", &[&user])
                    .await?
                    .get(0);
                let quoted_password: String = transaction
                    .query_one("select quote_literal($1::TEXT)", &[&password])
                    .await?
                    .get(0);
                transaction
                    .execute(
                        &format!(
                            "create role {quoted_user} login password {quoted_password}"
                        ),
                        &[],
                    )
                    .await?;
                transaction
                    .execute(
                        "insert into lakesoul_user (user_name, created_by_domain)
                         values ($1::TEXT, $2::TEXT)
                         on conflict (user_name) do nothing",
                        &[&user, &domain],
                    )
                    .await?;
                true
            }
        };

        let quoted_user: String = transaction
            .query_one("select quote_ident($1::TEXT)", &[&user])
            .await?
            .get(0);
        for role in [domain.to_string(), format!("{domain}_users")] {
            let quoted_role: String = transaction
                .query_one("select quote_ident($1::TEXT)", &[&role])
                .await?
                .get(0);
            transaction
                .execute(&format!("grant {quoted_role} to {quoted_user}"), &[])
                .await?;
        }
        transaction
            .execute(
                "insert into domain_user (domain, user_name, created_by)
                 values ($1::TEXT, $2::TEXT, $3::TEXT)
                 on conflict (domain, user_name) do nothing",
                &[&domain, &user, &created_by],
            )
            .await?;

        transaction.commit().await?;
        Ok(created)
    }

    /// Resolve a table path to its effective privilege for `user`.
    ///
    /// Uses the SQL resolver so a sidecar that connects with a domain-scoped
    /// metadata user can still resolve a cross-domain read grant.
    pub async fn table_privilege_by_path(
        &self,
        path: &str,
        user: &str,
        domain: &str,
    ) -> Result<Option<Privilege>> {
        // The SQL resolver is SECURITY DEFINER, so a sidecar whose metadata
        // account is confined to one domain can still resolve a cross-domain
        // read grant. Fall back to the direct join on deployments that have
        // the ACL tables but have not installed meta_rbac_init.sql yet.
        let function_result = {
            let pooled = self.pooled_client();
            let locked = pooled.lock().await;
            let connection = locked.get(QueryType::RW).await?;
            let installed: bool = connection
                .query_one(
                    "select to_regprocedure(
                        'lakesoul_table_privilege_by_path(text,text,text)'
                     ) is not null",
                    &[],
                )
                .await?
                .get(0);
            if installed {
                let row = connection
                    .query_opt(
                        "select lakesoul_table_privilege_by_path(
                            $1::TEXT, $2::TEXT, $3::TEXT
                         )",
                        &[&path, &user, &domain],
                    )
                    .await?;
                Some(
                    row.and_then(|row| row.get::<_, Option<String>>(0))
                        .map(|value| Privilege::parse(&value)),
                )
            } else {
                None
            }
        };
        if let Some(privilege) = function_result {
            return Ok(privilege);
        }
        let Some(access) =
            AclView::load_table_by_path(self, user, &[domain.to_string()], path).await?
        else {
            return Ok(None);
        };
        let view = AclView::load(self, user, &[domain.to_string()]).await?;
        Ok(Some(view.effective_table_privilege_in_schema(
            &access.namespace,
            &access.schema,
            &access.table,
        )))
    }

    /// Resolve a file or directory inside a table to that table's effective
    /// privilege. A parent directory (the bucket root or a namespace root) is
    /// deliberately not resolved: listing it must not inherit the ACL of one
    /// table below it.
    pub async fn table_privilege_by_prefix(
        &self,
        path: &str,
        user: &str,
        domain: &str,
    ) -> Result<Option<Privilege>> {
        let function_result = {
            let pooled = self.pooled_client();
            let locked = pooled.lock().await;
            let connection = locked.get(QueryType::RW).await?;
            let installed: bool = connection
                .query_one(
                    "select to_regprocedure(
                        'lakesoul_table_privilege_by_prefix(text,text,text)'
                     ) is not null",
                    &[],
                )
                .await?
                .get(0);
            if installed {
                let row = connection
                    .query_opt(
                        "select lakesoul_table_privilege_by_prefix(
                            $1::TEXT, $2::TEXT, $3::TEXT
                         )",
                        &[&path, &user, &domain],
                    )
                    .await?;
                Some(
                    row.and_then(|row| row.get::<_, Option<String>>(0))
                        .map(|value| Privilege::parse(&value)),
                )
            } else {
                None
            }
        };
        if let Some(privilege) = function_result {
            return Ok(privilege);
        }
        // Without the SQL helper, only an exact table root can be resolved.
        self.table_privilege_by_path(path, user, domain).await
    }

    /// Resolve the full access record for a table path, including RLS flags
    /// and the user's column grants. The S3 proxy uses it to refuse direct
    /// file access to tables whose rows or columns are restricted.
    pub async fn table_access_by_path(
        &self,
        path: &str,
        user: &str,
        domain: &str,
    ) -> Result<Option<TableAccess>> {
        let Some(access) =
            AclView::load_table_by_path(self, user, &[domain.to_string()], path).await?
        else {
            return Ok(None);
        };
        let view = AclView::load(self, user, &[domain.to_string()]).await?;
        Ok(view.effective_table_access_in_schema(
            &access.namespace,
            &access.schema,
            &access.table,
        ))
    }

    /// Whether a direct file read of the table at `path` would bypass row or
    /// column restrictions. Uses the SECURITY DEFINER SQL resolver when it is
    /// installed, so a domain-scoped S3 proxy account can still see the table;
    /// otherwise falls back to the Rust resolver.
    pub async fn direct_access_restricted_by_path(
        &self,
        path: &str,
        user: &str,
        domain: &str,
    ) -> Result<Option<bool>> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let installed: bool = connection
            .query_one(
                "select to_regprocedure(
                    'lakesoul_direct_access_restricted_by_path(text,text,text)'
                 ) is not null",
                &[],
            )
            .await?
            .get(0);
        if installed {
            let row = connection
                .query_opt(
                    "select lakesoul_direct_access_restricted_by_path(
                        $1::TEXT, $2::TEXT, $3::TEXT
                     )",
                    &[&path, &user, &domain],
                )
                .await?;
            return Ok(row.map(|row| row.get(0)));
        }
        drop(connection);
        drop(locked);
        Ok(self
            .table_access_by_path(path, user, domain)
            .await?
            .map(|access| access.restricted_for_direct_access()))
    }

    /// Resolve one table id to its effective privilege for `user` in `domain`.
    ///
    /// The explicit-domain SQL resolver is used when available; otherwise the
    /// Rust resolver reproduces the same rules.
    pub async fn table_privilege_by_id(
        &self,
        table_id: &str,
        user: &str,
        domain: &str,
    ) -> Result<Option<Privilege>> {
        let function_result = {
            let pooled = self.pooled_client();
            let locked = pooled.lock().await;
            let connection = locked.get(QueryType::RW).await?;
            let installed: bool = connection
                .query_one(
                    "select to_regprocedure(
                        'lakesoul_effective_table_privilege_for_domains(text,text,text[])'
                     ) is not null",
                    &[],
                )
                .await?
                .get(0);
            if installed {
                let row = connection
                    .query_opt(
                        "select lakesoul_effective_table_privilege_for_domains(
                            $1::TEXT, $2::TEXT, ARRAY[$3::TEXT]
                         )",
                        &[&table_id, &user, &domain],
                    )
                    .await?;
                Some(
                    row.and_then(|row| row.get::<_, Option<String>>(0))
                        .map(|value| Privilege::parse(&value)),
                )
            } else {
                None
            }
        };
        if let Some(privilege) = function_result {
            return Ok(privilege);
        }
        let (namespace, schema, table) = {
            let pooled = self.pooled_client();
            let locked = pooled.lock().await;
            let connection = locked.get(QueryType::RW).await?;
            let row = connection
                .query_opt(
                    "select table_namespace, table_name,
                            coalesce(nullif(pg_schema, ''), 'public')
                     from table_info where table_id = $1::TEXT",
                    &[&table_id],
                )
                .await?;
            let Some(row) = row else {
                return Ok(None);
            };
            (
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
            )
        };
        // Cap the table privilege at the namespace privilege, matching
        // `AclView::effective_table_privilege()` and the SQL effective resolver.
        let view = AclView::load(self, user, &[domain.to_string()]).await?;
        Ok(Some(view.effective_table_privilege_in_schema(
            &namespace, &schema, &table,
        )))
    }

    /// Apply table ACL mutations atomically.
    ///
    /// The SQL front end computes one statement's changes, then calls this so
    /// a multi-table or multi-grantee statement either lands completely or not
    /// at all. All touched `table_info` rows are share-locked in `table_id`
    /// order before anything is written:
    ///
    /// - a concurrent `DROP TABLE` waits for this transaction instead of
    ///   removing the row between validation and the ACL write;
    /// - a deterministic lock order keeps two bulk statements from deadlocking;
    /// - a missing or public table rejects the whole statement.
    ///
    /// Cross-domain write grants and domain-wide grants for another domain are
    /// refused here too, as the same rules are enforced by the pg-wire layer.
    pub async fn apply_acl_changes(&self, changes: &[AclChange]) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }

        let mut table_ids: Vec<&str> = changes.iter().map(AclChange::table_id).collect();
        table_ids.sort_unstable();
        table_ids.dedup();

        let pooled = self.pooled_client();
        let guard = pooled.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;

        let mut domains = HashMap::with_capacity(table_ids.len());
        for table_id in table_ids {
            let row = transaction
                .query_opt(
                    "select domain from table_info
                     where table_id = $1::TEXT for share",
                    &[&table_id],
                )
                .await?;
            let Some(row) = row else {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} no longer exists"
                )));
            };
            let domain: String = row.get(0);
            if is_public_domain(&domain) {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "public tables are open and take no ACL".to_string(),
                ));
            }
            domains.insert(table_id.to_string(), domain);
        }

        for change in changes {
            let table_id = change.table_id();
            let table_domain = domains.get(table_id).ok_or_else(|| {
                LakeSoulMetaDataError::Internal(format!(
                    "ACL change for unvalidated table {table_id}"
                ))
            })?;

            let (grantee_domain, grantee_kind, grantee) = match change {
                AclChange::GrantTable {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                }
                | AclChange::RevokeTable {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                }
                | AclChange::GrantColumn {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                }
                | AclChange::RevokeColumn {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                } => (grantee_domain, grantee_kind, grantee),
            };

            if grantee.is_empty() || grantee_domain.is_empty() {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "an ACL grantee and its domain cannot be empty".to_string(),
                ));
            }
            if *grantee_kind == AclGranteeKind::Domain
                && (grantee != "*" || grantee_domain != table_domain)
            {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "a domain grant applies to the table's own domain only".to_string(),
                ));
            }

            match change {
                AclChange::GrantTable {
                    privilege,
                    select_grant_option,
                    write_grant_option,
                    granted_by,
                    ..
                } => {
                    if *privilege == Privilege::None {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a grant must be ro or rw".to_string(),
                        ));
                    }
                    if *privilege == Privilege::Write && grantee_domain != table_domain {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a cross-domain grant can only be read-only".to_string(),
                        ));
                    }
                    transaction
                        .execute(
                            "insert into table_acl
                               (table_id, grantee_domain, grantee_kind, grantee,
                                privilege, select_grant_option, write_grant_option,
                                granted_by)
                             values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT,
                                     $5::TEXT, $6::BOOLEAN, $7::BOOLEAN, $8::TEXT)
                             on conflict
                                 (table_id, grantee_domain, grantee_kind, grantee)
                             do update set
                                 privilege = case
                                     when excluded.privilege = 'rw' then 'rw'
                                     when table_acl.privilege = 'rw' then 'rw'
                                     else 'ro'
                                 end,
                                 -- GRANT is additive: an existing option
                                 -- survives a later grant without it. A write
                                 -- grant obtained for the first time only
                                 -- carries the option this statement gave.
                                 select_grant_option =
                                     table_acl.select_grant_option
                                     or excluded.select_grant_option,
                                 write_grant_option = case
                                     when excluded.privilege = 'rw'
                                          and table_acl.privilege <> 'rw'
                                         then excluded.write_grant_option
                                     else table_acl.write_grant_option
                                          or excluded.write_grant_option
                                 end,
                                 granted_by = excluded.granted_by,
                                 updated_at = now()",
                            &[
                                &table_id,
                                grantee_domain,
                                &grantee_kind.as_str(),
                                grantee,
                                &privilege.as_str(),
                                select_grant_option,
                                write_grant_option,
                                granted_by,
                            ],
                        )
                        .await?;
                }
                AclChange::RevokeTable {
                    scope,
                    grant_option_only,
                    cascade,
                    privileged,
                    granted_by,
                    ..
                } => {
                    revoke_table_acl(
                        &transaction,
                        table_id,
                        table_domain,
                        grantee_domain,
                        grantee_kind.as_str(),
                        grantee,
                        *scope,
                        *grant_option_only,
                        *cascade,
                        *privileged,
                        granted_by,
                    )
                    .await?;
                }
                AclChange::GrantColumn {
                    column,
                    privilege,
                    grant_option,
                    granted_by,
                    ..
                } => {
                    if column.is_empty() {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a column grant must name a column".to_string(),
                        ));
                    }
                    if *privilege != ColumnPrivilegeKind::Select
                        && grantee_domain != table_domain
                    {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a cross-domain column grant can only be SELECT".to_string(),
                        ));
                    }
                    transaction
                        .execute(
                            "insert into table_column_acl
                               (table_id, grantee_domain, grantee_kind, grantee,
                                column_name, privilege, grant_option, granted_by)
                             values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT,
                                     $5::TEXT, $6::TEXT, $7::BOOLEAN, $8::TEXT)
                             on conflict
                                 (table_id, grantee_domain, grantee_kind, grantee,
                                  column_name, privilege)
                             do update set
                                 grant_option = table_column_acl.grant_option
                                     or excluded.grant_option,
                                 granted_by = excluded.granted_by,
                                 updated_at = now()",
                            &[
                                &table_id,
                                grantee_domain,
                                &grantee_kind.as_str(),
                                grantee,
                                column,
                                &privilege.as_str(),
                                grant_option,
                                granted_by,
                            ],
                        )
                        .await?;
                }
                AclChange::RevokeColumn {
                    column,
                    privilege,
                    grant_option_only,
                    cascade,
                    privileged,
                    granted_by,
                    ..
                } => {
                    if column.is_empty() {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a column revoke must name a column".to_string(),
                        ));
                    }
                    revoke_column_acl(
                        &transaction,
                        table_id,
                        table_domain,
                        grantee_domain,
                        grantee_kind.as_str(),
                        grantee,
                        column,
                        *privilege,
                        *grant_option_only,
                        *cascade,
                        *privileged,
                        granted_by,
                    )
                    .await?;
                }
            }
        }

        transaction.commit().await?;
        Ok(())
    }

    /// Apply schema ACL mutations atomically.
    ///
    /// All touched `pg.schemas` rows are share-locked in (namespace, schema)
    /// order first. For the first explicit mutation of a schema in the
    /// public domain the legacy default is skipped (public-domain schemas
    /// always follow namespace rules); for any other schema a domain-wide
    /// USAGE row is materialized first so switching to explicit mode does
    /// not by itself revoke the legacy namespace-reader default. Rows are
    /// never deleted on revoke: an all-false row keeps the schema in
    /// explicit mode.
    pub async fn apply_schema_acl_changes(
        &self,
        changes: &[SchemaAclChange],
    ) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut keys: Vec<(&str, &str)> = changes
            .iter()
            .map(|change| (change.namespace(), change.schema()))
            .collect();
        keys.sort_unstable();
        keys.dedup();

        let pooled = self.pooled_client();
        let guard = pooled.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;

        let mut schemas: HashMap<(String, String), (String, String)> = HashMap::new();
        for (namespace, schema) in &keys {
            if schema.eq_ignore_ascii_case(PUBLIC_PG_SCHEMA) {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "GRANT/REVOKE ON SCHEMA public is not supported".to_string(),
                ));
            }
            let row = transaction
                .query_opt(
                    "select domain, coalesce(creator, '')
                     from pg.schemas
                     where schema_namespace = $1::TEXT
                       and schema_name = $2::TEXT
                     for share",
                    &[namespace, schema],
                )
                .await?;
            let Some(row) = row else {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "schema \"{schema}\" does not exist"
                )));
            };
            schemas.insert(
                (namespace.to_string(), schema.to_string()),
                (row.get(0), row.get(1)),
            );
        }

        // Materialize the legacy default once per schema before the first
        // explicit mutation touches it.
        for (namespace, schema) in &keys {
            let (domain, creator) = schemas
                .get(&(namespace.to_string(), schema.to_string()))
                .cloned()
                .unwrap_or_default();
            if is_public_domain(&domain) {
                continue;
            }
            let count: i64 = transaction
                .query_one(
                    "select count(*) from pg.schema_acl
                     where schema_namespace = $1::TEXT and schema_name = $2::TEXT",
                    &[namespace, schema],
                )
                .await?
                .get(0);
            if count == 0 {
                let granted_by = if creator.is_empty() {
                    changes
                        .iter()
                        .find_map(|change| match change {
                            SchemaAclChange::Grant { granted_by, .. }
                            | SchemaAclChange::Revoke { granted_by, .. } => {
                                Some(granted_by.clone())
                            }
                        })
                        .unwrap_or_default()
                } else {
                    creator
                };
                transaction
                    .execute(
                        "insert into pg.schema_acl
                           (schema_namespace, schema_name, grantee_domain,
                            grantee_kind, grantee, usage, create_priv,
                            usage_grant_option, create_grant_option, granted_by)
                         values ($1::TEXT, $2::TEXT, $3::TEXT, 'domain', '*',
                                 true, false, false, false, $4::TEXT)
                         on conflict do nothing",
                        &[namespace, schema, &domain, &granted_by],
                    )
                    .await?;
            }
        }

        for change in changes {
            let namespace = change.namespace().to_string();
            let schema = change.schema().to_string();
            let (schema_domain, _) = schemas
                .get(&(namespace.clone(), schema.clone()))
                .cloned()
                .unwrap_or_default();
            let (grantee_domain, grantee_kind, grantee) = match change {
                SchemaAclChange::Grant {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                }
                | SchemaAclChange::Revoke {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                } => (grantee_domain, grantee_kind, grantee),
            };
            if grantee.is_empty() || grantee_domain.is_empty() {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "an ACL grantee and its domain cannot be empty".to_string(),
                ));
            }
            if *grantee_kind == AclGranteeKind::Domain
                && (grantee != "*" || grantee_domain != &schema_domain)
            {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "a domain grant applies to the schema's own domain only".to_string(),
                ));
            }
            match change {
                SchemaAclChange::Grant {
                    usage,
                    create_priv,
                    usage_grant_option,
                    create_grant_option,
                    granted_by,
                    ..
                } => {
                    if !usage && !create_priv {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a schema grant must name USAGE or CREATE".to_string(),
                        ));
                    }
                    if *create_priv && grantee_domain != &schema_domain {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a cross-domain schema grant can only be USAGE".to_string(),
                        ));
                    }
                    transaction
                        .execute(
                            "insert into pg.schema_acl
                               (schema_namespace, schema_name, grantee_domain,
                                grantee_kind, grantee, usage, create_priv,
                                usage_grant_option, create_grant_option, granted_by)
                             values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT,
                                     $5::TEXT, $6::BOOLEAN, $7::BOOLEAN,
                                     $8::BOOLEAN, $9::BOOLEAN, $10::TEXT)
                             on conflict
                                 (schema_namespace, schema_name, grantee_domain,
                                  grantee_kind, grantee)
                             do update set
                                 usage = pg.schema_acl.usage or excluded.usage,
                                 create_priv =
                                     pg.schema_acl.create_priv
                                     or excluded.create_priv,
                                 usage_grant_option =
                                     pg.schema_acl.usage_grant_option
                                     or (excluded.usage
                                         and excluded.usage_grant_option),
                                 create_grant_option =
                                     pg.schema_acl.create_grant_option
                                     or (excluded.create_priv
                                         and excluded.create_grant_option),
                                 granted_by = excluded.granted_by,
                                 updated_at = now()",
                            &[
                                &namespace,
                                &schema,
                                grantee_domain,
                                &grantee_kind.as_str(),
                                grantee,
                                usage,
                                create_priv,
                                usage_grant_option,
                                create_grant_option,
                                granted_by,
                            ],
                        )
                        .await?;
                }
                SchemaAclChange::Revoke {
                    usage,
                    create_priv,
                    grant_option_only,
                    cascade,
                    privileged,
                    granted_by,
                    ..
                } => {
                    revoke_schema_acl(
                        &transaction,
                        &namespace,
                        &schema,
                        grantee_domain,
                        grantee_kind.as_str(),
                        grantee,
                        *usage,
                        *create_priv,
                        *grant_option_only,
                        *cascade,
                        *privileged,
                        granted_by,
                    )
                    .await?;
                }
            }
        }

        transaction.commit().await?;
        Ok(())
    }
}

impl MetaDataClient {
    /// Apply database (namespace) ACL mutations atomically.
    ///
    /// Namespace rows are share-locked in name order. Public-domain
    /// namespaces are open and take no ACL; every grantee must belong to the
    /// namespace's own domain. A revoke never deletes the row: `none` hides
    /// the namespace from a same-domain user, `ro` leaves read access.
    pub async fn apply_namespace_acl_changes(
        &self,
        changes: &[NamespaceAclChange],
    ) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut namespaces: Vec<&str> =
            changes.iter().map(NamespaceAclChange::namespace).collect();
        namespaces.sort_unstable();
        namespaces.dedup();

        let pooled = self.pooled_client();
        let guard = pooled.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;

        let mut domains: HashMap<String, String> = HashMap::new();
        for namespace in namespaces {
            let row = transaction
                .query_opt(
                    "select domain from namespace where namespace = $1::TEXT for share",
                    &[&namespace],
                )
                .await?;
            let Some(row) = row else {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "database \"{namespace}\" does not exist"
                )));
            };
            let domain: String = row.get(0);
            if is_public_domain(&domain) {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "public databases are open and take no ACL".to_string(),
                ));
            }
            domains.insert(namespace.to_string(), domain);
        }

        for change in changes {
            let namespace = change.namespace();
            let domain = domains.get(namespace).ok_or_else(|| {
                LakeSoulMetaDataError::Internal(format!(
                    "database ACL change for unvalidated namespace {namespace}"
                ))
            })?;
            let (grantee_domain, grantee_kind, grantee) = match change {
                NamespaceAclChange::Grant {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                }
                | NamespaceAclChange::Revoke {
                    grantee_domain,
                    grantee_kind,
                    grantee,
                    ..
                } => (grantee_domain, grantee_kind, grantee),
            };
            if grantee.is_empty() || grantee_domain.is_empty() {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "an ACL grantee and its domain cannot be empty".to_string(),
                ));
            }
            if *grantee_kind == AclGranteeKind::Domain
                && (grantee != "*" || grantee_domain != domain)
            {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "a public grant applies to the database's own domain only"
                        .to_string(),
                ));
            }
            if grantee_domain != domain {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::PermissionDenied(
                    "a database grant must be in the database's domain".to_string(),
                ));
            }
            match change {
                NamespaceAclChange::Grant {
                    privilege,
                    granted_by,
                    ..
                } => {
                    if *privilege == Privilege::None {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::PermissionDenied(
                            "a grant must be ro or rw".to_string(),
                        ));
                    }
                    transaction
                        .execute(
                            "insert into namespace_acl \
                               (namespace, grantee_domain, grantee_kind, grantee, \
                                privilege, granted_by) \
                             values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, \
                                     $5::TEXT, $6::TEXT) \
                             on conflict \
                                 (namespace, grantee_domain, grantee_kind, grantee) \
                             do update set \
                                 privilege = case \
                                     when excluded.privilege = 'rw' then 'rw' \
                                     when namespace_acl.privilege = 'rw' then 'rw' \
                                     else 'ro' \
                                 end, \
                                 granted_by = excluded.granted_by, \
                                 updated_at = now()",
                            &[
                                &namespace,
                                grantee_domain,
                                &grantee_kind.as_str(),
                                grantee,
                                &privilege.as_str(),
                                granted_by,
                            ],
                        )
                        .await?;
                }
                NamespaceAclChange::Revoke {
                    scope, granted_by, ..
                } => {
                    let initial = match scope {
                        AclRevokeScope::All | AclRevokeScope::Read => "none",
                        AclRevokeScope::Write => "ro",
                    };
                    transaction
                        .execute(
                            "insert into namespace_acl \
                               (namespace, grantee_domain, grantee_kind, grantee, \
                                privilege, granted_by) \
                             values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, \
                                     $5::TEXT, $6::TEXT) \
                             on conflict \
                                 (namespace, grantee_domain, grantee_kind, grantee) \
                             do update set \
                                 privilege = case \
                                     when excluded.privilege = 'none' then 'none' \
                                     when namespace_acl.privilege = 'none' then 'none' \
                                     else 'ro' \
                                 end, \
                                 granted_by = excluded.granted_by, \
                                 updated_at = now()",
                            &[
                                &namespace,
                                grantee_domain,
                                &grantee_kind.as_str(),
                                grantee,
                                &initial,
                                granted_by,
                            ],
                        )
                        .await?;
                }
            }
        }

        transaction.commit().await?;
        Ok(())
    }
}

/// Load one schema ACL row for update, with its grantor.
async fn load_schema_grant_row(
    tx: &tokio_postgres::Transaction<'_>,
    namespace: &str,
    schema: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
) -> Result<Option<(bool, bool, bool, bool, String)>> {
    let row = tx
        .query_opt(
            "select usage, create_priv, usage_grant_option,
                    create_grant_option, granted_by
             from pg.schema_acl
             where schema_namespace = $1::TEXT
               and schema_name = $2::TEXT
               and grantee_domain = $3::TEXT
               and grantee_kind = $4::TEXT
               and grantee = $5::TEXT
             for update",
            &[
                &namespace,
                &schema,
                &grantee_domain,
                &grantee_kind,
                &grantee,
            ],
        )
        .await?;
    Ok(row.map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))))
}

/// Revoke a schema grant, optionally cascading through the grantor chain.
///
/// Mirrors `revoke_table_acl`: a non-privileged actor may revoke only rows
/// they granted (or a grant to themselves); `RESTRICT` refuses while
/// dependent grants issued by the grantee exist in scope; `CASCADE`
/// revokes them too. Grant-option-only revokes keep the privilege.
#[allow(clippy::too_many_arguments)]
async fn revoke_schema_acl(
    tx: &tokio_postgres::Transaction<'_>,
    namespace: &str,
    schema: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
    revoke_usage: bool,
    revoke_create: bool,
    grant_option_only: bool,
    cascade: bool,
    privileged: bool,
    actor: &str,
) -> Result<()> {
    let mut queue: VecDeque<(String, String, String)> = VecDeque::new();
    queue.push_back((
        grantee_domain.to_string(),
        grantee_kind.to_string(),
        grantee.to_string(),
    ));
    let mut visited: HashSet<(String, String, String)> = HashSet::new();
    let mut first = true;
    while let Some((domain, kind, name)) = queue.pop_front() {
        if !visited.insert((domain.clone(), kind.clone(), name.clone())) {
            continue;
        }
        let Some((_, _, _, _, granted_by)) =
            load_schema_grant_row(tx, namespace, schema, &domain, &kind, &name).await?
        else {
            first = false;
            continue;
        };
        let self_revoke = kind == AclGranteeKind::User.as_str() && name == actor;
        if first && !privileged && granted_by != actor && !self_revoke {
            return Err(LakeSoulMetaDataError::PermissionDenied(format!(
                "permission denied to revoke privileges on schema {schema}"
            )));
        }
        // Dependent grants: rows the revoked grantee issued, in scope.
        let rows = tx
            .query(
                "select grantee_domain, grantee_kind, grantee, usage,
                        create_priv, usage_grant_option, create_grant_option
                 from pg.schema_acl
                 where schema_namespace = $1::TEXT
                   and schema_name = $2::TEXT
                   and granted_by = $3::TEXT",
                &[&namespace, &schema, &name],
            )
            .await?;
        let in_scope =
            |usage: bool, create_priv: bool, usage_opt: bool, create_opt: bool| -> bool {
                (revoke_usage && (usage || (grant_option_only && usage_opt)))
                    || (revoke_create
                        && (create_priv || (grant_option_only && create_opt)))
            };
        let mut dependents: Vec<(String, String, String)> = Vec::new();
        for row in &rows {
            if in_scope(row.get(3), row.get(4), row.get(5), row.get(6)) {
                dependents.push((row.get(0), row.get(1), row.get(2)));
            }
        }
        if !dependents.is_empty() && !cascade {
            return Err(LakeSoulMetaDataError::DependentObjects(format!(
                "cannot revoke privileges on schema {schema}: dependent \
                 privileges exist (use CASCADE)"
            )));
        }
        if cascade {
            for dependent in dependents {
                queue.push_back(dependent);
            }
        }
        if first && grant_option_only {
            tx.execute(
                "update pg.schema_acl
                 set usage_grant_option = case when $6::BOOLEAN then false
                                               else usage_grant_option end,
                     create_grant_option = case when $7::BOOLEAN then false
                                                else create_grant_option end,
                     updated_at = now()
                 where schema_namespace = $1::TEXT
                   and schema_name = $2::TEXT
                   and grantee_domain = $3::TEXT
                   and grantee_kind = $4::TEXT
                   and grantee = $5::TEXT",
                &[
                    &namespace,
                    &schema,
                    &domain,
                    &kind,
                    &name,
                    &revoke_usage,
                    &revoke_create,
                ],
            )
            .await?;
        } else {
            tx.execute(
                "update pg.schema_acl
                 set usage = case when $6::BOOLEAN then false else usage end,
                     usage_grant_option =
                         case when $6::BOOLEAN then false
                              else usage_grant_option end,
                     create_priv =
                         case when $7::BOOLEAN then false else create_priv end,
                     create_grant_option =
                         case when $7::BOOLEAN then false
                              else create_grant_option end,
                     updated_at = now()
                 where schema_namespace = $1::TEXT
                   and schema_name = $2::TEXT
                   and grantee_domain = $3::TEXT
                   and grantee_kind = $4::TEXT
                   and grantee = $5::TEXT",
                &[
                    &namespace,
                    &schema,
                    &domain,
                    &kind,
                    &name,
                    &revoke_usage,
                    &revoke_create,
                ],
            )
            .await?;
        }
        first = false;
    }
    Ok(())
}

#[derive(Debug)]
struct TableGrantRow {
    granted_by: String,
}

#[derive(Debug)]
struct ColumnGrantRow {
    privilege: ColumnPrivilegeKind,
    granted_by: String,
}

#[derive(Debug)]
struct DependentTableGrant {
    grantee_domain: String,
    grantee_kind: String,
    grantee: String,
    privilege: Privilege,
}

#[derive(Debug)]
struct DependentColumnGrant {
    grantee_domain: String,
    grantee_kind: String,
    grantee: String,
    column: String,
    privilege: ColumnPrivilegeKind,
}

fn table_grant_in_scope(privilege: Privilege, scope: AclRevokeScope) -> bool {
    (scope.includes_select() && privilege.can_read())
        || (scope.includes_write() && privilege.can_write())
}

/// A table revoke of SELECT/ALL removes the whole table grant (write implies
/// read), so every column grant the revoked grantor issued is dependent. A
/// write-only revoke leaves the read part and cascades only write columns.
fn table_revoke_cascades_column(
    privilege: ColumnPrivilegeKind,
    scope: AclRevokeScope,
) -> bool {
    match privilege {
        ColumnPrivilegeKind::Select => scope.includes_select(),
        ColumnPrivilegeKind::Insert | ColumnPrivilegeKind::Update => {
            scope.includes_select() || scope.includes_write()
        }
    }
}

fn column_grant_in_scope(privilege: ColumnPrivilegeKind, scope: AclRevokeScope) -> bool {
    match privilege {
        ColumnPrivilegeKind::Select => scope.includes_select(),
        ColumnPrivilegeKind::Insert | ColumnPrivilegeKind::Update => {
            scope.includes_write()
        }
    }
}

/// Whether a table revoke cascades a column grant the revoked grantor issued.
///
/// A full read revoke removes the whole table grant, so it reaches write
/// column grants too. A grant-option-only revoke leaves the privilege in
/// place: losing the SELECT option invalidates only SELECT column grants, and
/// losing the write option only INSERT/UPDATE ones.
fn table_cascade_covers_column(
    privilege: ColumnPrivilegeKind,
    scope: AclRevokeScope,
    grant_option_only: bool,
) -> bool {
    if grant_option_only {
        column_grant_in_scope(privilege, scope)
    } else {
        table_revoke_cascades_column(privilege, scope)
    }
}

async fn load_table_grant_row(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
) -> Result<Option<TableGrantRow>> {
    let row = tx
        .query_opt(
            "select granted_by
             from table_acl
             where table_id = $1::TEXT
               and grantee_domain = $2::TEXT
               and grantee_kind = $3::TEXT
               and grantee = $4::TEXT
             for update",
            &[&table_id, &grantee_domain, &grantee_kind, &grantee],
        )
        .await?;
    Ok(row.map(|row| TableGrantRow {
        granted_by: row.get(0),
    }))
}

async fn load_column_grant_rows(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
    column: &str,
    privilege: Option<ColumnPrivilegeKind>,
) -> Result<Vec<ColumnGrantRow>> {
    let rows = tx
        .query(
            "select privilege, granted_by
             from table_column_acl
             where table_id = $1::TEXT
               and grantee_domain = $2::TEXT
               and grantee_kind = $3::TEXT
               and grantee = $4::TEXT
               and column_name = $5::TEXT
             for update",
            &[&table_id, &grantee_domain, &grantee_kind, &grantee, &column],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| ColumnGrantRow {
            privilege: ColumnPrivilegeKind::parse(&row.get::<_, String>(0)),
            granted_by: row.get(1),
        })
        .filter(|row| privilege.is_none_or(|wanted| wanted == row.privilege))
        .collect())
}

async fn table_grants_granted_by(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    grantor: &str,
) -> Result<Vec<DependentTableGrant>> {
    let rows = tx
        .query(
            "select grantee_domain, grantee_kind, grantee, privilege
             from table_acl
             where table_id = $1::TEXT
               and granted_by = $2::TEXT
               and privilege <> 'none'",
            &[&table_id, &grantor],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| DependentTableGrant {
            grantee_domain: row.get(0),
            grantee_kind: row.get(1),
            grantee: row.get(2),
            privilege: Privilege::parse(&row.get::<_, String>(3)),
        })
        .collect())
}

async fn column_grants_granted_by(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    grantor: &str,
) -> Result<Vec<DependentColumnGrant>> {
    let rows = tx
        .query(
            "select grantee_domain, grantee_kind, grantee, column_name, privilege
             from table_column_acl
             where table_id = $1::TEXT
               and granted_by = $2::TEXT",
            &[&table_id, &grantor],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| DependentColumnGrant {
            grantee_domain: row.get(0),
            grantee_kind: row.get(1),
            grantee: row.get(2),
            column: row.get(3),
            privilege: ColumnPrivilegeKind::parse(&row.get::<_, String>(4)),
        })
        .collect())
}

/// Revoke a table grant, optionally cascading to grants the grantee issued.
///
/// The pg-wire layer has already checked that a non-owner either holds the
/// grant option or is revoking their own grant; `privileged` is the owner or
/// space-admin bypass. A dependent grant exists when the revoked grantee was
/// the `granted_by` of another grant, which is PostgreSQL's grantor chain in
/// this metadata model. `RESTRICT` (the default) refuses when such grants
/// exist; `CASCADE` revokes them too.
#[allow(clippy::too_many_arguments)]
async fn revoke_table_acl(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    table_domain: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
    scope: AclRevokeScope,
    grant_option_only: bool,
    cascade: bool,
    privileged: bool,
    actor: &str,
) -> Result<()> {
    let mut queue: VecDeque<(String, String, String)> = VecDeque::new();
    queue.push_back((
        grantee_domain.to_string(),
        grantee_kind.to_string(),
        grantee.to_string(),
    ));
    let mut visited: HashSet<(String, String, String)> = HashSet::new();
    let mut first = true;
    while let Some((domain, kind, name)) = queue.pop_front() {
        if !visited.insert((domain.clone(), kind.clone(), name.clone())) {
            continue;
        }
        let Some(row) = load_table_grant_row(tx, table_id, &domain, &kind, &name).await?
        else {
            // No explicit row: a same-domain user still inherits the default
            // ro, so revoking SELECT/ALL must leave an explicit none. A
            // non-privileged grantor has nothing to revoke.
            let self_revoke = kind == AclGranteeKind::User.as_str() && name == actor;
            if first
                && !grant_option_only
                && scope.includes_select()
                && domain == table_domain
                && (privileged || self_revoke)
                && kind != AclGranteeKind::Group.as_str()
            {
                tx.execute(
                    "insert into table_acl
                       (table_id, grantee_domain, grantee_kind, grantee,
                        privilege, select_grant_option, write_grant_option,
                        granted_by)
                     values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, 'none',
                             false, false, $5::TEXT)
                     on conflict
                         (table_id, grantee_domain, grantee_kind, grantee)
                     do update set
                         privilege = 'none',
                         select_grant_option = false,
                         write_grant_option = false,
                         granted_by = excluded.granted_by,
                         updated_at = now()",
                    &[&table_id, &domain, &kind, &name, &actor],
                )
                .await?;
            }
            first = false;
            continue;
        };
        let self_revoke = kind == AclGranteeKind::User.as_str() && name == actor;
        if first && !privileged && row.granted_by != actor && !self_revoke {
            return Err(LakeSoulMetaDataError::PermissionDenied(format!(
                "permission denied to revoke privileges on table {table_id}"
            )));
        }

        let table_dependents = table_grants_granted_by(tx, table_id, &name).await?;
        let column_dependents = column_grants_granted_by(tx, table_id, &name).await?;
        let table_dependent_count = table_dependents
            .iter()
            .filter(|dependent| table_grant_in_scope(dependent.privilege, scope))
            .count();
        let column_dependent_count = column_dependents
            .iter()
            .filter(|dependent| {
                table_cascade_covers_column(dependent.privilege, scope, grant_option_only)
            })
            .count();
        if (table_dependent_count > 0 || column_dependent_count > 0) && !cascade {
            return Err(LakeSoulMetaDataError::DependentObjects(format!(
                "cannot revoke privileges on table {table_id}: dependent \
                 privileges exist (use CASCADE)"
            )));
        }
        if cascade {
            for dependent in table_dependents {
                if table_grant_in_scope(dependent.privilege, scope) {
                    queue.push_back((
                        dependent.grantee_domain,
                        dependent.grantee_kind,
                        dependent.grantee,
                    ));
                }
            }
            for dependent in column_dependents {
                if table_cascade_covers_column(
                    dependent.privilege,
                    scope,
                    grant_option_only,
                ) {
                    revoke_column_acl(
                        tx,
                        table_id,
                        table_domain,
                        &dependent.grantee_domain,
                        &dependent.grantee_kind,
                        &dependent.grantee,
                        &dependent.column,
                        Some(dependent.privilege),
                        false,
                        true,
                        true,
                        actor,
                    )
                    .await?;
                }
            }
        }

        if first && grant_option_only {
            // Keep the privilege, drop only the option the statement named.
            tx.execute(
                "update table_acl
                 set select_grant_option = case when $5::BOOLEAN then false
                                                else select_grant_option end,
                     write_grant_option = case when $6::BOOLEAN then false
                                               else write_grant_option end,
                     updated_at = now()
                 where table_id = $1::TEXT
                   and grantee_domain = $2::TEXT
                   and grantee_kind = $3::TEXT
                   and grantee = $4::TEXT",
                &[
                    &table_id,
                    &domain,
                    &kind,
                    &name,
                    &scope.includes_select(),
                    &scope.includes_write(),
                ],
            )
            .await?;
        } else if scope.includes_select() {
            // Write implies read, so removing SELECT removes the whole grant.
            if domain == table_domain {
                // An explicit none overrides the same-domain default ro;
                // without it, removing the row would make the table visible
                // again.
                tx.execute(
                    "insert into table_acl
                       (table_id, grantee_domain, grantee_kind, grantee,
                        privilege, select_grant_option, write_grant_option,
                        granted_by)
                     values ($1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, 'none',
                             false, false, $5::TEXT)
                     on conflict
                         (table_id, grantee_domain, grantee_kind, grantee)
                     do update set
                         privilege = 'none',
                         select_grant_option = false,
                         write_grant_option = false,
                         granted_by = excluded.granted_by,
                         updated_at = now()",
                    &[&table_id, &domain, &kind, &name, &actor],
                )
                .await?;
            } else {
                // A cross-domain user had no default access; drop the row
                // instead of leaving a redundant none.
                tx.execute(
                    "delete from table_acl
                     where table_id = $1::TEXT
                       and grantee_domain = $2::TEXT
                       and grantee_kind = $3::TEXT
                       and grantee = $4::TEXT",
                    &[&table_id, &domain, &kind, &name],
                )
                .await?;
            }
        } else {
            // Write implies read, so removing write leaves ro. A missing row
            // already has the same-domain ro default.
            tx.execute(
                "update table_acl
                 set privilege = case when privilege = 'rw' then 'ro'
                                      else privilege end,
                     write_grant_option = false,
                     updated_at = now()
                 where table_id = $1::TEXT
                   and grantee_domain = $2::TEXT
                   and grantee_kind = $3::TEXT
                   and grantee = $4::TEXT",
                &[&table_id, &domain, &kind, &name],
            )
            .await?;
        }
        first = false;
    }
    Ok(())
}

/// Revoke one column grant (or every command on the column), cascading to
/// column grants the grantee issued on the same column.
#[allow(clippy::too_many_arguments)]
async fn revoke_column_acl(
    tx: &tokio_postgres::Transaction<'_>,
    table_id: &str,
    _table_domain: &str,
    grantee_domain: &str,
    grantee_kind: &str,
    grantee: &str,
    column: &str,
    privilege: Option<ColumnPrivilegeKind>,
    grant_option_only: bool,
    cascade: bool,
    privileged: bool,
    actor: &str,
) -> Result<()> {
    type ColumnTarget = (String, String, String, String, Option<ColumnPrivilegeKind>);
    let mut queue: VecDeque<ColumnTarget> = VecDeque::new();
    queue.push_back((
        grantee_domain.to_string(),
        grantee_kind.to_string(),
        grantee.to_string(),
        column.to_string(),
        privilege,
    ));
    let mut visited: HashSet<ColumnTarget> = HashSet::new();
    let mut first = true;
    while let Some((domain, kind, name, column, privilege)) = queue.pop_front() {
        let target = (
            domain.clone(),
            kind.clone(),
            name.clone(),
            column.clone(),
            privilege,
        );
        if !visited.insert(target) {
            continue;
        }
        let rows = load_column_grant_rows(
            tx, table_id, &domain, &kind, &name, &column, privilege,
        )
        .await?;
        let self_revoke = kind == AclGranteeKind::User.as_str() && name == actor;
        let mut authorized = false;
        for row in rows {
            if first && !privileged && row.granted_by != actor && !self_revoke {
                continue;
            }
            authorized = true;
            let dependents = column_grants_granted_by(tx, table_id, &name).await?;
            let dependents: Vec<DependentColumnGrant> = dependents
                .into_iter()
                .filter(|dependent| {
                    dependent.column == column && dependent.privilege == row.privilege
                })
                .collect();
            if !dependents.is_empty() && !cascade {
                return Err(LakeSoulMetaDataError::DependentObjects(format!(
                    "cannot revoke privileges on table {table_id}.{column}: \
                     dependent privileges exist (use CASCADE)"
                )));
            }
            if cascade {
                for dependent in dependents {
                    queue.push_back((
                        dependent.grantee_domain,
                        dependent.grantee_kind,
                        dependent.grantee,
                        dependent.column,
                        Some(dependent.privilege),
                    ));
                }
            }
            if first && grant_option_only {
                tx.execute(
                    "update table_column_acl
                     set grant_option = false, updated_at = now()
                     where table_id = $1::TEXT
                       and grantee_domain = $2::TEXT
                       and grantee_kind = $3::TEXT
                       and grantee = $4::TEXT
                       and column_name = $5::TEXT
                       and privilege = $6::TEXT",
                    &[
                        &table_id,
                        &domain,
                        &kind,
                        &name,
                        &column,
                        &row.privilege.as_str(),
                    ],
                )
                .await?;
            } else {
                tx.execute(
                    "delete from table_column_acl
                     where table_id = $1::TEXT
                       and grantee_domain = $2::TEXT
                       and grantee_kind = $3::TEXT
                       and grantee = $4::TEXT
                       and column_name = $5::TEXT
                       and privilege = $6::TEXT",
                    &[
                        &table_id,
                        &domain,
                        &kind,
                        &name,
                        &column,
                        &row.privilege.as_str(),
                    ],
                )
                .await?;
            }
        }
        if first && !privileged && !authorized {
            return Err(LakeSoulMetaDataError::PermissionDenied(format!(
                "permission denied to revoke privileges on table {table_id}.{column}"
            )));
        }
        first = false;
    }
    Ok(())
}

impl MetaDataClient {
    /// Apply RLS/policy DDL atomically.
    ///
    /// The front end validates ownership and expression syntax; this method
    /// only serializes against a concurrent `DROP TABLE` and writes the
    /// metadata rows in one transaction.
    pub async fn apply_policy_changes(&self, changes: &[PolicyChange]) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }

        let mut table_ids: Vec<&str> =
            changes.iter().map(PolicyChange::table_id).collect();
        table_ids.sort_unstable();
        table_ids.dedup();

        let pooled = self.pooled_client();
        let guard = pooled.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;

        for table_id in table_ids {
            let row = transaction
                .query_opt(
                    "select 1 from table_info
                     where table_id = $1::TEXT for share",
                    &[&table_id],
                )
                .await?;
            if row.is_none() {
                transaction.rollback().await?;
                return Err(LakeSoulMetaDataError::NotFound(format!(
                    "table {table_id} no longer exists"
                )));
            }
        }

        for change in changes {
            match change {
                PolicyChange::SetTableRls {
                    table_id,
                    enabled,
                    forced,
                    updated_by,
                } => {
                    transaction
                        .execute(
                            "insert into table_rls
                               (table_id, enabled, forced, updated_by)
                             values ($1::TEXT, coalesce($2::BOOLEAN, false),
                                     coalesce($3::BOOLEAN, false), $4::TEXT)
                             on conflict (table_id) do update set
                                 enabled = coalesce($2::BOOLEAN, table_rls.enabled),
                                 forced = coalesce($3::BOOLEAN, table_rls.forced),
                                 updated_by = excluded.updated_by,
                                 updated_at = now()",
                            &[table_id, enabled, forced, updated_by],
                        )
                        .await?;
                }
                PolicyChange::CreatePolicy { policy, created_by } => {
                    validate_policy_expression_fields(
                        policy.command,
                        policy.using_expr.as_deref(),
                        policy.check_expr.as_deref(),
                    )?;
                    let roles: Vec<String> =
                        policy.roles.iter().map(PolicyRole::as_str).collect();
                    let inserted = transaction
                        .execute(
                            "insert into row_policy
                               (table_id, policy_name, permissive, command,
                                roles, using_expr, check_expr, created_by)
                             values ($1::TEXT, $2::TEXT, $3::BOOLEAN,
                                     $4::TEXT, $5::TEXT[], $6::TEXT, $7::TEXT,
                                     $8::TEXT)
                             on conflict (table_id, policy_name) do nothing",
                            &[
                                &policy.table_id,
                                &policy.name,
                                &policy.permissive,
                                &policy.command.as_str(),
                                &roles,
                                &policy.using_expr,
                                &policy.check_expr,
                                created_by,
                            ],
                        )
                        .await?;
                    if inserted == 0 {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                            "policy \"{}\" already exists on table {}",
                            policy.name, policy.table_id
                        )));
                    }
                }
                PolicyChange::AlterPolicy {
                    table_id,
                    policy_name,
                    new_name,
                    roles,
                    using_expr,
                    check_expr,
                } => {
                    let row = transaction
                        .query_opt(
                            "select command, roles, using_expr, check_expr
                             from row_policy
                             where table_id = $1::TEXT and policy_name = $2::TEXT
                             for update",
                            &[table_id, policy_name],
                        )
                        .await?;
                    let Some(row) = row else {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "policy \"{policy_name}\" does not exist on table {table_id}"
                        )));
                    };
                    let command = PolicyCommand::parse(&row.get::<_, String>(0));
                    let stored_roles: Vec<String> = row.get(1);
                    let stored_using: Option<String> = row.get(2);
                    let stored_check: Option<String> = row.get(3);
                    let final_roles: Vec<String> = match roles {
                        Some(roles) => roles.iter().map(PolicyRole::as_str).collect(),
                        None => stored_roles,
                    };
                    let final_using = using_expr.clone().unwrap_or(stored_using);
                    let final_check = check_expr.clone().unwrap_or(stored_check);
                    validate_policy_expression_fields(
                        command,
                        final_using.as_deref(),
                        final_check.as_deref(),
                    )?;
                    let final_name = new_name
                        .as_ref()
                        .map(|name| name.as_str())
                        .unwrap_or(policy_name);
                    if final_name != policy_name {
                        let exists = transaction
                            .query_opt(
                                "select 1 from row_policy
                                 where table_id = $1::TEXT and policy_name = $2::TEXT",
                                &[table_id, &final_name],
                            )
                            .await?;
                        if exists.is_some() {
                            transaction.rollback().await?;
                            return Err(LakeSoulMetaDataError::AlreadyExists(format!(
                                "policy \"{final_name}\" already exists on table {table_id}"
                            )));
                        }
                    }
                    transaction
                        .execute(
                            "update row_policy
                             set policy_name = $3::TEXT,
                                 roles = $4::TEXT[],
                                 using_expr = $5::TEXT,
                                 check_expr = $6::TEXT,
                                 updated_at = now()
                             where table_id = $1::TEXT and policy_name = $2::TEXT",
                            &[
                                table_id,
                                policy_name,
                                &final_name,
                                &final_roles,
                                &final_using,
                                &final_check,
                            ],
                        )
                        .await?;
                }
                PolicyChange::DropPolicy {
                    table_id,
                    policy_name,
                    if_exists,
                } => {
                    let deleted = transaction
                        .execute(
                            "delete from row_policy
                             where table_id = $1::TEXT and policy_name = $2::TEXT",
                            &[table_id, policy_name],
                        )
                        .await?;
                    if deleted == 0 && !if_exists {
                        transaction.rollback().await?;
                        return Err(LakeSoulMetaDataError::NotFound(format!(
                            "policy \"{policy_name}\" does not exist on table {table_id}"
                        )));
                    }
                }
            }
        }

        transaction.commit().await?;
        Ok(())
    }

    /// Grant (`ro`/`rw`/`none`) one table privilege to a user.
    ///
    /// Cross-domain `rw` is refused: only read-only grants may cross a domain
    /// boundary. Public tables are not grantable.
    pub async fn grant_table_privilege(
        &self,
        table_id: &str,
        grantee_domain: &str,
        grantee: &str,
        privilege: Privilege,
        granted_by: &str,
    ) -> Result<()> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        let row = connection
            .query_one(
                "select domain, creator from table_info where table_id = $1::TEXT",
                &[&table_id],
            )
            .await
            .map_err(|_| {
                LakeSoulMetaDataError::NotFound(format!("table {table_id} not found"))
            })?;
        let table_domain: String = row.get(0);
        if is_public_domain(&table_domain) {
            return Err(LakeSoulMetaDataError::Internal(
                "public tables are open and take no ACL".to_string(),
            ));
        }
        if grantee_domain != table_domain && privilege == Privilege::Write {
            return Err(LakeSoulMetaDataError::Internal(
                "a cross-domain grant can only be read-only".to_string(),
            ));
        }
        connection
            .execute(
                "insert into table_acl
                   (table_id, grantee_domain, grantee_kind, grantee, privilege,
                    granted_by)
                 values ($1::TEXT, $2::TEXT, 'user', $3::TEXT, $4::TEXT, $5::TEXT)
                 on conflict (table_id, grantee_domain, grantee_kind, grantee)
                 do update set privilege = excluded.privilege,
                               granted_by = excluded.granted_by,
                               updated_at = now()",
                &[
                    &table_id,
                    &grantee_domain,
                    &grantee,
                    &privilege.as_str(),
                    &granted_by,
                ],
            )
            .await?;
        Ok(())
    }

    pub async fn revoke_table_privilege(
        &self,
        table_id: &str,
        grantee_domain: &str,
        grantee: &str,
    ) -> Result<()> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        connection
            .execute(
                "delete from table_acl
                 where table_id = $1::TEXT and grantee_domain = $2::TEXT
                   and grantee_kind = 'user' and grantee = $3::TEXT",
                &[&table_id, &grantee_domain, &grantee],
            )
            .await?;
        Ok(())
    }

    /// Grant the migration's domain-wide rw row for one table.
    pub async fn grant_table_domain_privilege(
        &self,
        table_id: &str,
        privilege: Privilege,
        granted_by: &str,
    ) -> Result<()> {
        let pooled = self.pooled_client();
        let locked = pooled.lock().await;
        let connection = locked.get(QueryType::RW).await?;
        connection
            .execute(
                "insert into table_acl
                   (table_id, grantee_domain, grantee_kind, grantee, privilege,
                    granted_by)
                 select table_id, domain, 'domain', '*', $2::TEXT, $3::TEXT
                 from table_info where table_id = $1::TEXT
                 on conflict (table_id, grantee_domain, grantee_kind, grantee)
                 do update set privilege = excluded.privilege,
                               granted_by = excluded.granted_by,
                               updated_at = now()",
                &[&table_id, &privilege.as_str(), &granted_by],
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_rules_cover_defaults_and_public() {
        assert_eq!(
            table_privilege("team_a", false, false, true, None, true),
            Privilege::Read
        );
        assert_eq!(
            table_privilege("team_a", false, false, false, None, true),
            Privilege::None
        );
        assert_eq!(
            table_privilege("team_a", false, false, false, Some(Privilege::Read), true),
            Privilege::Read
        );
        assert_eq!(
            table_privilege("team_a", false, false, false, Some(Privilege::Write), true),
            Privilege::Read
        );
        assert_eq!(
            table_privilege("team_a", true, false, true, Some(Privilege::None), true),
            Privilege::Write
        );
        assert_eq!(
            table_privilege("public", false, false, false, Some(Privilege::None), true),
            Privilege::Write
        );
    }

    #[test]
    fn owner_and_admin_are_limited_to_the_session_domain() {
        // A cross-domain session cannot use ownership or space-admin rights.
        assert_eq!(
            table_privilege("team_a", true, false, false, None, true),
            Privilege::None
        );
        assert_eq!(
            table_privilege("team_a", false, true, false, None, true),
            Privilege::None
        );
        // An explicit cross-domain grant still applies, but only as read.
        assert_eq!(
            table_privilege("team_a", true, false, false, Some(Privilege::Read), true),
            Privilege::Read
        );
        assert_eq!(
            table_privilege("team_a", false, true, false, Some(Privilege::Read), true),
            Privilege::Read
        );
        // An explicit deny is not overridden by owner/admin identity.
        assert_eq!(
            table_privilege("team_a", true, false, false, Some(Privilege::None), true),
            Privilege::None
        );
        assert_eq!(
            table_privilege("team_a", false, true, false, Some(Privilege::None), true),
            Privilege::None
        );
        // The same domain keeps the owner/admin shortcut.
        assert_eq!(
            table_privilege("team_a", true, false, true, None, true),
            Privilege::Write
        );
        assert_eq!(
            table_privilege("team_a", false, true, true, None, true),
            Privilege::Write
        );

        assert_eq!(
            namespace_privilege("team_a", true, false, false, None),
            Privilege::None
        );
        assert_eq!(
            namespace_privilege("team_a", false, true, false, None),
            Privilege::None
        );
        assert_eq!(
            namespace_privilege("team_a", true, false, true, None),
            Privilege::Write
        );
        assert_eq!(
            namespace_privilege("team_a", false, true, true, None),
            Privilege::Write
        );
    }

    #[test]
    fn namespace_default_is_rw_only_in_the_same_domain() {
        assert_eq!(
            namespace_privilege("team_a", false, false, true, None),
            Privilege::Write
        );
        assert_eq!(
            namespace_privilege("team_a", false, false, false, None),
            Privilege::None
        );
        assert_eq!(
            namespace_privilege("team_a", false, false, true, Some(Privilege::Read)),
            Privilege::Read
        );
        assert_eq!(
            namespace_privilege("public", false, false, false, None),
            Privilege::Write
        );
    }
}
