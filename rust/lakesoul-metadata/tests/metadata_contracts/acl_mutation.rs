// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Atomic table ACL mutations used by the pg-wire GRANT/REVOKE statements.

use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata::acl::{
    AclChange, AclGranteeKind, AclRevokeScope, ColumnPrivilegeKind, Privilege,
};
use lakesoul_metadata_proto::entity::TableInfo;

const NAMESPACE: &str = "default";

fn unique(tag: &str) -> String {
    format!("acl_change_{tag}_{}", uuid::Uuid::new_v4().simple())
}

async fn create_table(
    client: &MetaDataClient,
    name: &str,
    domain: &str,
    creator: &str,
) -> String {
    let table_id = format!("table_{}", uuid::Uuid::new_v4());
    client
        .create_table(TableInfo {
            table_id: table_id.clone(),
            table_name: name.to_string(),
            table_namespace: NAMESPACE.to_string(),
            table_path: format!("file:///tmp/{name}"),
            table_schema: "[]".to_string(),
            table_schema_arrow_ipc: Vec::new(),
            table_schema_arrow_ipc_json_hash: String::new(),
            properties: "{}".to_string(),
            partitions: ";".to_string(),
            domain: domain.to_string(),
            creator: creator.to_string(),
            pg_schema: "public".to_string(),
        })
        .await
        .unwrap();
    table_id
}

fn grant(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    privilege: Privilege,
) -> AclChange {
    AclChange::GrantTable {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        privilege,
        select_grant_option: false,
        write_grant_option: false,
        granted_by: "alice".to_string(),
    }
}

fn revoke(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    scope: AclRevokeScope,
) -> AclChange {
    AclChange::RevokeTable {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        scope,
        grant_option_only: false,
        cascade: false,
        privileged: true,
        granted_by: "alice".to_string(),
    }
}

fn grant_with_options(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    privilege: Privilege,
    select_grant_option: bool,
    write_grant_option: bool,
    granted_by: &str,
) -> AclChange {
    AclChange::GrantTable {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        privilege,
        select_grant_option,
        write_grant_option,
        granted_by: granted_by.to_string(),
    }
}

fn revoke_grant_option(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    scope: AclRevokeScope,
    cascade: bool,
    granted_by: &str,
) -> AclChange {
    AclChange::RevokeTable {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        scope,
        grant_option_only: true,
        cascade,
        privileged: true,
        granted_by: granted_by.to_string(),
    }
}

fn revoke_cascade(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    scope: AclRevokeScope,
    cascade: bool,
    granted_by: &str,
) -> AclChange {
    AclChange::RevokeTable {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        scope,
        grant_option_only: false,
        cascade,
        privileged: true,
        granted_by: granted_by.to_string(),
    }
}

fn grant_column(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    column: &str,
    privilege: ColumnPrivilegeKind,
    grant_option: bool,
    granted_by: &str,
) -> AclChange {
    AclChange::GrantColumn {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        column: column.to_string(),
        privilege,
        grant_option,
        granted_by: granted_by.to_string(),
    }
}

fn revoke_column(
    table_id: &str,
    grantee_domain: &str,
    grantee_kind: AclGranteeKind,
    grantee: &str,
    column: &str,
    privilege: Option<ColumnPrivilegeKind>,
    grant_option_only: bool,
    cascade: bool,
    granted_by: &str,
) -> AclChange {
    AclChange::RevokeColumn {
        table_id: table_id.to_string(),
        grantee_domain: grantee_domain.to_string(),
        grantee_kind,
        grantee: grantee.to_string(),
        column: column.to_string(),
        privilege,
        grant_option_only,
        cascade,
        privileged: true,
        granted_by: granted_by.to_string(),
    }
}

#[tokio::test]
async fn user_grants_are_additive_and_revoke_collapses() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("user");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Read,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read
    );

    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Write,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Write
    );

    // GRANT SELECT must not downgrade an existing write grant.
    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Read,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Write
    );

    // Revoking write leaves read.
    client
        .apply_acl_changes(&[revoke(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::Write,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read
    );

    // Revoking read hides the table from a same-domain user.
    client
        .apply_acl_changes(&[revoke(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::Read,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::None
    );

    // GRANT restores access after an explicit none.
    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Write,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Write
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn domain_grants_and_cross_domain_grants() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("domain");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];
    let team_b = vec!["team_b".to_string()];

    // A domain grant gives every user of the table's domain write.
    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_a",
            AclGranteeKind::Domain,
            "*",
            Privilege::Write,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Write
    );

    // Revoking write from the domain leaves the same-domain read default.
    client
        .apply_acl_changes(&[revoke(
            &table_id,
            "team_a",
            AclGranteeKind::Domain,
            "*",
            AclRevokeScope::Write,
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read
    );

    // Cross-domain grants are read-only.
    let denied = client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_b",
            AclGranteeKind::User,
            "carol",
            Privilege::Write,
        )])
        .await;
    assert!(
        denied.is_err(),
        "a cross-domain write grant must be refused"
    );
    client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_b",
            AclGranteeKind::User,
            "carol",
            Privilege::Read,
        )])
        .await
        .unwrap();
    let carol = client.load_acl_view("carol", &team_b).await.unwrap();
    assert_eq!(
        carol.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read
    );

    // A domain grant cannot target a different domain.
    let denied = client
        .apply_acl_changes(&[grant(
            &table_id,
            "team_b",
            AclGranteeKind::Domain,
            "*",
            Privilege::Read,
        )])
        .await;
    assert!(
        denied.is_err(),
        "a domain grant must belong to the table's domain"
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn a_failed_change_rolls_back_the_whole_statement() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("atomic");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    let result = client
        .apply_acl_changes(&[
            grant(
                &table_id,
                "team_a",
                AclGranteeKind::User,
                "bob",
                Privilege::Write,
            ),
            grant(
                &table_id,
                "team_b",
                AclGranteeKind::User,
                "carol",
                Privilege::Write,
            ),
        ])
        .await;
    assert!(result.is_err(), "the invalid second change must fail");

    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read,
        "the first change must not survive the failed statement"
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn public_tables_take_no_acl() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("public");
    let table_id = create_table(&client, &name, "public", "alice").await;

    let result = client
        .apply_acl_changes(&[grant(
            &table_id,
            "public",
            AclGranteeKind::User,
            "bob",
            Privilege::Read,
        )])
        .await;
    assert!(result.is_err(), "public tables must not accept ACL rows");

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn grant_option_is_additive_and_revocable() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("grant_option");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    // SELECT WITH GRANT OPTION.
    client
        .apply_acl_changes(&[grant_with_options(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Read,
            true,
            false,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert_eq!(access.privilege, Privilege::Read);
    assert!(access.select_grant_option);
    assert!(!access.write_grant_option);
    assert!(access.table_grantable(Privilege::Read));
    assert!(!access.table_grantable(Privilege::Write));

    // GRANT ALL without an option adds write but keeps the SELECT option and
    // does not hand out a write option.
    client
        .apply_acl_changes(&[grant_with_options(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Write,
            false,
            false,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert_eq!(access.privilege, Privilege::Write);
    assert!(access.select_grant_option);
    assert!(!access.write_grant_option);

    // GRANT ALL WITH GRANT OPTION adds both options.
    client
        .apply_acl_changes(&[grant_with_options(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Write,
            true,
            true,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert!(access.select_grant_option);
    assert!(access.write_grant_option);

    // REVOKE GRANT OPTION FOR SELECT keeps the write privilege and option.
    client
        .apply_acl_changes(&[revoke_grant_option(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::Read,
            false,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert_eq!(access.privilege, Privilege::Write);
    assert!(!access.select_grant_option);
    assert!(access.write_grant_option);

    // REVOKE GRANT OPTION FOR ALL clears the remaining option.
    client
        .apply_acl_changes(&[revoke_grant_option(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::All,
            false,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert_eq!(access.privilege, Privilege::Write);
    assert!(!access.select_grant_option);
    assert!(!access.write_grant_option);

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn revoke_restricts_or_cascades_to_dependent_grants() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("cascade");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    client
        .apply_acl_changes(&[grant_with_options(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            Privilege::Read,
            true,
            false,
            "alice",
        )])
        .await
        .unwrap();
    // bob delegates the grant; the row records bob as the grantor.
    client
        .apply_acl_changes(&[grant_with_options(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "carol",
            Privilege::Read,
            false,
            false,
            "bob",
        )])
        .await
        .unwrap();
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    assert_eq!(
        carol.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read
    );

    // RESTRICT, the default, refuses because bob has issued a grant.
    let error = client
        .apply_acl_changes(&[revoke_cascade(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::Read,
            false,
            "alice",
        )])
        .await
        .expect_err("dependent grants must block a RESTRICT revoke");
    assert!(
        matches!(
            error,
            lakesoul_metadata::LakeSoulMetaDataError::DependentObjects(_)
        ),
        "unexpected error: {error:?}"
    );
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    assert_eq!(
        carol.effective_table_privilege(NAMESPACE, &name),
        Privilege::Read,
        "a failed revoke must not change anything"
    );

    // CASCADE removes bob and the grant he issued.
    client
        .apply_acl_changes(&[revoke_cascade(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            AclRevokeScope::Read,
            true,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    assert_eq!(
        bob.effective_table_privilege(NAMESPACE, &name),
        Privilege::None
    );
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    assert_eq!(
        carol.effective_table_privilege(NAMESPACE, &name),
        Privilege::None
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn column_grant_option_cascades_on_the_same_column() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("column_option");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    client
        .apply_acl_changes(&[grant_column(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            "id",
            ColumnPrivilegeKind::Select,
            true,
            "alice",
        )])
        .await
        .unwrap();
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert!(access.column_grantable("id", ColumnPrivilegeKind::Select));
    assert!(!access.column_grantable("id", ColumnPrivilegeKind::Update));

    client
        .apply_acl_changes(&[grant_column(
            &table_id,
            "team_b",
            AclGranteeKind::User,
            "carol",
            "id",
            ColumnPrivilegeKind::Select,
            false,
            "bob",
        )])
        .await
        .unwrap();
    let team_b = vec!["team_b".to_string()];
    let carol = client.load_acl_view("carol", &team_b).await.unwrap();
    assert!(
        carol
            .table_access(NAMESPACE, &name)
            .unwrap()
            .column_allowed("id", ColumnPrivilegeKind::Select)
    );

    client
        .apply_acl_changes(&[revoke_column(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            "id",
            Some(ColumnPrivilegeKind::Select),
            true,
            true,
            "alice",
        )])
        .await
        .unwrap();
    // bob keeps the column privilege but loses the option; the grant bob
    // issued to carol is gone.
    let bob = client.load_acl_view("bob", &team_a).await.unwrap();
    let access = bob.table_access(NAMESPACE, &name).unwrap();
    assert!(access.column_allowed("id", ColumnPrivilegeKind::Select));
    assert!(!access.column_grantable("id", ColumnPrivilegeKind::Select));
    let carol = client.load_acl_view("carol", &team_b).await.unwrap();
    assert!(
        !carol.table_access(NAMESPACE, &name).is_some_and(
            |access| access.column_allowed("id", ColumnPrivilegeKind::Select)
        )
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}

#[tokio::test]
async fn grant_option_revoke_cascades_only_the_named_column_command() {
    let client = MetaDataClient::from_env().await.unwrap();
    let name = unique("column_option_scope");
    let table_id = create_table(&client, &name, "team_a", "alice").await;
    let team_a = vec!["team_a".to_string()];

    for kind in [ColumnPrivilegeKind::Select, ColumnPrivilegeKind::Insert] {
        client
            .apply_acl_changes(&[grant_column(
                &table_id,
                "team_a",
                AclGranteeKind::User,
                "bob",
                "id",
                kind,
                true,
                "alice",
            )])
            .await
            .unwrap();
    }
    for kind in [ColumnPrivilegeKind::Select, ColumnPrivilegeKind::Insert] {
        client
            .apply_acl_changes(&[grant_column(
                &table_id,
                "team_a",
                AclGranteeKind::User,
                "carol",
                "id",
                kind,
                false,
                "bob",
            )])
            .await
            .unwrap();
    }
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    let access = carol.table_access(NAMESPACE, &name).unwrap();
    assert!(access.columns.allows("id", ColumnPrivilegeKind::Select));
    assert!(access.columns.allows("id", ColumnPrivilegeKind::Insert));

    // Revoking only the SELECT grant option must leave the INSERT grant bob
    // issued intact, and vice versa.
    client
        .apply_acl_changes(&[revoke_column(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            "id",
            Some(ColumnPrivilegeKind::Select),
            true,
            true,
            "alice",
        )])
        .await
        .unwrap();
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    let access = carol.table_access(NAMESPACE, &name).unwrap();
    assert!(!access.columns.allows("id", ColumnPrivilegeKind::Select));
    assert!(access.columns.allows("id", ColumnPrivilegeKind::Insert));

    client
        .apply_acl_changes(&[revoke_column(
            &table_id,
            "team_a",
            AclGranteeKind::User,
            "bob",
            "id",
            Some(ColumnPrivilegeKind::Insert),
            true,
            true,
            "alice",
        )])
        .await
        .unwrap();
    let carol = client.load_acl_view("carol", &team_a).await.unwrap();
    assert!(
        !carol
            .table_access(NAMESPACE, &name)
            .is_some_and(|access| access
                .columns
                .allows("id", ColumnPrivilegeKind::Insert))
    );

    client.drop_table(&name, NAMESPACE).await.unwrap();
}
