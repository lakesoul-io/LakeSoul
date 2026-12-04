// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL role directory for the pg-wire catalog.
//!
//! The metadata database already stores roles and memberships in the real
//! PostgreSQL catalogs (`pg_roles` / `pg_auth_members`): `CREATE USER` creates
//! a login role and grants the domain roles, and direct metadata clients use
//! the same graph for RLS. pg-wire reads one snapshot per connection and
//! exposes it as `pg_roles` / `pg_auth_members`, so `\du` and catalog joins see
//! real OIDs instead of the process-local role list.

use std::collections::HashMap;

use lakesoul_metadata::acl::{PgRoleInfo, PgRoleMembership};
use lakesoul_metadata::{MetaDataClient, Result};

#[derive(Debug, Clone, Default)]
pub(crate) struct RoleDirectory {
    roles: Vec<PgRoleInfo>,
    memberships: Vec<PgRoleMembership>,
    by_oid: HashMap<i32, usize>,
    by_name: HashMap<String, usize>,
}

impl RoleDirectory {
    pub(crate) async fn load(client: &MetaDataClient) -> Result<Self> {
        let (roles, memberships) = client.load_pg_role_catalog().await?;
        Ok(Self::new(roles, memberships))
    }

    pub(crate) fn new(
        roles: Vec<PgRoleInfo>,
        memberships: Vec<PgRoleMembership>,
    ) -> Self {
        let by_oid = roles
            .iter()
            .enumerate()
            .map(|(index, role)| (role.oid, index))
            .collect();
        let by_name = roles
            .iter()
            .enumerate()
            .map(|(index, role)| (role.name.clone(), index))
            .collect();
        Self {
            roles,
            memberships,
            by_oid,
            by_name,
        }
    }

    pub(crate) fn roles(&self) -> &[PgRoleInfo] {
        &self.roles
    }

    pub(crate) fn memberships(&self) -> &[PgRoleMembership] {
        &self.memberships
    }

    pub(crate) fn role(&self, oid: i32) -> Option<&PgRoleInfo> {
        self.by_oid.get(&oid).map(|index| &self.roles[*index])
    }

    pub(crate) fn role_by_name(&self, name: &str) -> Option<&PgRoleInfo> {
        self.by_name.get(name).map(|index| &self.roles[*index])
    }

    /// Direct memberships of `member`: the roles it belongs to, as
    /// PostgreSQL's `\du` reports them.
    pub(crate) fn member_of(&self, member_oid: i32) -> Vec<&PgRoleInfo> {
        self.memberships
            .iter()
            .filter(|membership| membership.member_id == member_oid)
            .filter_map(|membership| self.role(membership.role_id))
            .collect()
    }

    /// Names of every role `member` belongs to, transitively. Used for
    /// role-targeted policies and group grants.
    pub(crate) fn effective_role_names(&self, member: &str) -> Vec<String> {
        let Some(member) = self.role_by_name(member) else {
            return Vec::new();
        };
        let mut seen = std::collections::HashSet::new();
        let mut pending = vec![member.oid];
        while let Some(oid) = pending.pop() {
            for membership in self
                .memberships
                .iter()
                .filter(|membership| membership.member_id == oid)
            {
                if seen.insert(membership.role_id)
                    && let Some(role) = self.role(membership.role_id)
                {
                    pending.push(role.oid);
                }
            }
        }
        let mut names: Vec<String> = seen
            .into_iter()
            .filter_map(|oid| self.role(oid))
            .map(|role| role.name.clone())
            .collect();
        names.sort();
        names
    }
}
