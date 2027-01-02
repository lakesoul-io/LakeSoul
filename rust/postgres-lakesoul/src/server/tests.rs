// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Tests for connection-local session routing.
//!
//! These tests require the metadata PostgreSQL the metadata client resolves —
//! `LAKESOUL_PG_URL`, or its built-in local default when the variable is
//! absent (see `script/meta_init_for_local_test.sh`). There is no
//! availability gate on purpose: a missing database fails the tests loudly
//! instead of silently skipping them.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::limits::Limits;
use datafusion::prelude::SessionContext;
use datafusion_postgres::DfSessionService;
use datafusion_postgres::QueryHook;
use datafusion_postgres::pgwire;
use datafusion_postgres::pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use datafusion_postgres::pgwire::api::results::{FieldInfo, Response, SendableRowStream};
use datafusion_postgres::pgwire::api::store::PortalStore;
use datafusion_postgres::pgwire::api::{ClientInfo, ClientPortalStore};
use datafusion_postgres::pgwire::messages::data::DataRow;
use datafusion_postgres::testing::MockClient;
use futures::{Sink, StreamExt};
use lakesoul_metadata::MetaDataClient;
use pgwire::api::auth::StartupHandler;
use pgwire::api::stmt::QueryParser;
use pgwire::api::{
    METADATA_DATABASE, METADATA_USER, PgWireConnectionState, SessionExtensions,
};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::extendedquery::{
    Bind, Close, Execute, Parse, Sync as PgSync, TARGET_TYPE_BYTE_PORTAL,
    TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::simplequery::Query;
use pgwire::messages::{
    PgWireBackendMessage, PgWireFrontendMessage, ProtocolVersion,
    response::TransactionStatus, startup::SecretKey,
};

use super::{ConnectionSession, LakeSoulQueryRouter, LakeSoulStartupHandler};
use crate::session::{PgSessionFactory, SessionIdentity, SessionSettings};
use crate::transport::TransportControl;

/// Time zone configured by `SessionSettings::default()`.
const DEFAULT_TIME_ZONE: &str = "UTC";

#[test]
fn rewrite_special_statements_materializes_volatile_multi_use_cte() {
    let sql = "WITH t AS (SELECT random() AS x) \
               SELECT a.x = b.x AS same FROM t a CROSS JOIN t b";
    let rewritten = super::rewrite_special_statements(sql, false).unwrap();
    assert!(
        rewritten.to_ascii_lowercase().contains("as materialized"),
        "multi-use volatile CTE must be materialized: {rewritten}"
    );
    assert_eq!(
        super::rewrite_special_statements(sql, true).unwrap(),
        sql,
        "IVM analyzes the original CTE shape"
    );
}

async fn test_factory() -> Arc<PgSessionFactory> {
    let meta_client = Arc::new(
        MetaDataClient::from_env()
            .await
            .expect("PostgreSQL required"),
    );
    Arc::new(
        PgSessionFactory::new(
            meta_client,
            &lakesoul_datafusion::cli::CoreArgs::from_env(),
            Arc::new(datafusion_postgres::auth::AuthManager::new()),
        )
        .expect("failed to create session factory"),
    )
}

/// Simulate one connection startup: create a session and attach it to a
/// mock client's `SessionExtensions`, mirroring
/// `LakeSoulStartupHandler::establish_session`.
async fn attach_session(
    factory: &PgSessionFactory,
    client: &mut MockClient,
    user: &str,
) -> Arc<ConnectionSession> {
    attach_session_with_limits(factory, client, user, crate::limits::Limits::default())
        .await
}

/// The same, with the statement limits a test wants to exercise.
async fn attach_session_with_limits(
    factory: &PgSessionFactory,
    client: &mut MockClient,
    user: &str,
    limits: crate::limits::Limits,
) -> Arc<ConnectionSession> {
    // `default` is the namespace guaranteed by the metadata schema init;
    // PG maps the database parameter to a LakeSoul namespace.
    let session = factory
        .create_session(
            SessionIdentity {
                user: user.to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session");
    // The production service runs the crate's statement hooks; the mock must
    // behave like the real connection, or SQL paths they implement (SQL
    // `CLOSE`, `SET`, transactions) diverge from what tests exercise.
    let service = Arc::new(DfSessionService::new_with_hooks(
        Arc::clone(&session.context),
        crate::server::connection_statement_hooks(factory, &session),
    ));
    let server = crate::limits::ServerLimits::new(limits);
    // Mirror production setup: the metadata `SHOW`/`RESET` read starts from
    // the settings the session was created with.
    crate::session_settings::initialize_client_metadata(&session, client.metadata_mut());
    let defaults = crate::session_settings::SessionDefaults::capture(
        &session.context,
        client.metadata(),
        session.settings.read().search_path.clone(),
    );
    let state = Arc::new(ConnectionSession {
        session,
        service,
        cancellation: Arc::new(crate::cancel::QueryCancellation::new(
            Arc::clone(&server),
            user,
        )),
        transaction: crate::transaction::shared(),
        meta_client: Arc::clone(factory.meta_client()),
        permit: server
            .admit_connection()
            .expect("the test server admits a connection"),
        defaults: defaults.clone(),
        settings: Arc::new(crate::session_settings::SettingsGeneration::default()),
        limits: crate::limits::Limits::default(),
    });
    client.session_extensions().insert(ConnectionSession {
        session: Arc::clone(&state.session),
        service: Arc::clone(&state.service),
        cancellation: Arc::clone(&state.cancellation),
        // The block state is shared: the hooks read it from this copy, and
        // tests observe the same `Arc`.
        transaction: Arc::clone(&state.transaction),
        meta_client: Arc::clone(&state.meta_client),
        // The copy inserted for the client owns a slot of its own: a
        // `ConnectionPermit` is not cloneable, and the mock connection lives
        // as long as the test's client does.
        permit: server
            .admit_connection()
            .expect("the test server admits the inserted connection"),
        defaults,
        settings: Arc::new(crate::session_settings::SettingsGeneration::default()),
        limits: state.limits,
    });
    state
}

/// A `MockClient` whose transaction status is really tracked.
///
/// `MockClient::set_transaction_status` is a no-op, so neither the transaction
/// hook — which reads the client's status to answer `BEGIN`/`COMMIT` — nor a
/// test can observe a status a batch persisted. pgwire reports a failing
/// statement against the client's status, which is what the tests below
/// observe.
#[derive(Debug)]
struct TrackingClient {
    inner: MockClient,
    transaction_status: TransactionStatus,
}

impl TrackingClient {
    fn new(inner: MockClient) -> Self {
        Self {
            inner,
            transaction_status: TransactionStatus::Idle,
        }
    }
}

impl ClientInfo for TrackingClient {
    fn socket_addr(&self) -> std::net::SocketAddr {
        self.inner.socket_addr()
    }

    fn is_secure(&self) -> bool {
        self.inner.is_secure()
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.inner.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.inner.set_protocol_version(version);
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.inner.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.inner.set_pid_and_secret_key(pid, secret_key);
    }

    fn state(&self) -> PgWireConnectionState {
        self.inner.state()
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        self.inner.set_state(new_state);
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.transaction_status
    }

    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        self.transaction_status = new_status;
    }

    fn metadata(&self) -> &HashMap<String, String> {
        self.inner.metadata()
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        self.inner.metadata_mut()
    }

    fn session_extensions(&self) -> &SessionExtensions {
        self.inner.session_extensions()
    }

    fn sni_server_name(&self) -> Option<&str> {
        self.inner.sni_server_name()
    }

    fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
        self.inner.client_certificates()
    }
}

impl ClientPortalStore for TrackingClient {
    type PortalStore = <MockClient as ClientPortalStore>::PortalStore;

    fn portal_store(&self) -> &Self::PortalStore {
        self.inner.portal_store()
    }
}

impl Sink<PgWireBackendMessage> for TrackingClient {
    type Error = std::io::Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_ready(cx)
    }

    fn start_send(
        self: Pin<&mut Self>,
        item: PgWireBackendMessage,
    ) -> Result<(), Self::Error> {
        Pin::new(&mut self.get_mut().inner).start_send(item)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_close(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_close(cx)
    }
}

fn execution_time_zone(context: &SessionContext) -> Option<String> {
    context
        .state()
        .config()
        .options()
        .execution
        .time_zone
        .as_ref()
        .map(|time_zone| time_zone.as_str().to_string())
}

#[tokio::test]
async fn sessions_are_connection_local() {
    let factory = test_factory().await;
    let session_a = factory
        .create_session(
            SessionIdentity {
                user: "user_a".to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session A");
    let session_b = factory
        .create_session(
            SessionIdentity {
                user: "user_b".to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session B");

    assert!(!Arc::ptr_eq(&session_a.context, &session_b.context));
}

#[tokio::test]
async fn simple_query_routing_is_isolated() {
    let factory = test_factory().await;
    let mut client_a = MockClient::new();
    let mut client_b = MockClient::new();
    let state_a = attach_session(&factory, &mut client_a, "user_a").await;
    let state_b = attach_session(&factory, &mut client_b, "user_b").await;

    let router = LakeSoulQueryRouter::new();
    let responses = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client_a,
        "SET datafusion.execution.time_zone = 'America/New_York'",
    )
    .await
    .expect("SET on connection A");
    assert!(!responses.is_empty());

    // Connection A picked up the new time zone...
    assert_eq!(
        execution_time_zone(&state_a.session.context).as_deref(),
        Some("America/New_York")
    );
    // ...while connection B is unaffected.
    assert_eq!(
        execution_time_zone(&state_b.session.context).as_deref(),
        Some(DEFAULT_TIME_ZONE)
    );
}

#[tokio::test]
async fn extended_protocol_uses_connection_local_context() {
    let factory = test_factory().await;
    let mut client_a = MockClient::new();
    let mut client_b = MockClient::new();
    let state_a = attach_session(&factory, &mut client_a, "user_a").await;
    let state_b = attach_session(&factory, &mut client_b, "user_b").await;

    let router = LakeSoulQueryRouter::new();

    // Parse/Bind/Execute on connection A only.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client_a,
        Parse::new(
            None,
            "SET datafusion.execution.time_zone = 'Asia/Shanghai'".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse on connection A");

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client_a,
        Bind::new(None, None, vec![], vec![], vec![]),
    )
    .await
    .expect("bind on connection A");

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client_a,
        Execute::new(None, 0),
    )
    .await
    .expect("execute on connection A");

    // Connection A picked up the new time zone through the extended protocol,
    // proving both the parser and the executed context are connection-local.
    assert_eq!(
        execution_time_zone(&state_a.session.context).as_deref(),
        Some("Asia/Shanghai")
    );
    // Connection B is unaffected.
    assert_eq!(
        execution_time_zone(&state_b.session.context).as_deref(),
        Some(DEFAULT_TIME_ZONE)
    );
}

#[tokio::test]
async fn query_without_session_fails_fatal() {
    let factory = test_factory().await;
    // Factory exists but the (mock) connection never went through startup.
    let _ = factory;

    let router = LakeSoulQueryRouter::new();
    let mut client = MockClient::new();
    let result = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "SELECT 1",
    )
    .await;
    assert!(result.is_err(), "query must fail before startup");
    let err = result.unwrap_err().to_string();
    assert!(err.contains("session not initialized"), "{err}");
}

#[tokio::test]
async fn connection_close_releases_session() {
    let factory = test_factory().await;
    let session = factory
        .create_session(
            SessionIdentity {
                user: "user_a".to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session");
    let context = Arc::clone(&session.context);
    let baseline = Arc::strong_count(&context);

    let client = MockClient::new();
    let service = Arc::new(DfSessionService::new(Arc::clone(&session.context)));
    let server = crate::limits::ServerLimits::new(crate::limits::Limits::default());
    let defaults = crate::session_settings::SessionDefaults::capture(
        &session.context,
        client.metadata(),
        session.settings.read().search_path.clone(),
    );
    client.session_extensions().insert(ConnectionSession {
        session,
        service,
        cancellation: Arc::new(crate::cancel::QueryCancellation::new(
            Arc::clone(&server),
            "user_a",
        )),
        transaction: crate::transaction::shared(),
        meta_client: Arc::clone(factory.meta_client()),
        permit: server
            .admit_connection()
            .expect("the test server admits a connection"),
        defaults,
        settings: Arc::new(crate::session_settings::SettingsGeneration::default()),
        limits: crate::limits::Limits::default(),
    });
    assert!(Arc::strong_count(&context) > baseline);

    // Dropping the client releases its SessionExtensions, which drops the
    // connection-local state: both the `ConnectionSession` and the `PgSession`
    // (which holds its own `Arc<SessionContext>` reference) are released.
    drop(client);
    assert_eq!(Arc::strong_count(&context), baseline - 1);
}

/// Connection churn: a completed connection must give back all of its
/// session state, so retained memory does not grow with the number of
/// connections served. `pg_catalog` is a schema of the connection's catalog
/// and walks the connection's catalog list, which owns that catalog; while
/// that cycle stands, every closed connection keeps its catalog, providers
/// and `pg_catalog` tables alive.
#[tokio::test]
async fn completed_connections_retain_no_session_state() {
    const CONNECTIONS: usize = 16;
    let factory = test_factory().await;
    let handler = LakeSoulStartupHandler::new(
        Arc::clone(&factory),
        Arc::new(crate::cancel::CancelRegistry::new()),
        Arc::new(pgwire::api::ConnectionManager::new()),
        crate::limits::ServerLimits::new(crate::limits::Limits::default()),
    );
    let router = LakeSoulQueryRouter::new();
    let mut completed = Vec::with_capacity(CONNECTIONS);
    for _ in 0..CONNECTIONS {
        let mut client = MockClient::new();
        client
            .metadata_mut()
            .insert(METADATA_USER.to_string(), "user_a".to_string());
        client
            .metadata_mut()
            .insert(METADATA_DATABASE.to_string(), "default".to_string());
        handler
            .establish_session(&mut client, None)
            .await
            .expect("establish_session");
        // `pg_namespace` resolves the catalog list through `pg_catalog`. It
        // walks only catalog and schema names, so tables other tests drop
        // concurrently cannot fail the scan the way `pg_class` would.
        let results = run_query(
            &router,
            &mut client,
            "SELECT count(*) FROM pg_catalog.pg_namespace",
        )
        .await;
        assert_eq!(first_column(&results).len(), 1);

        let state = client
            .session_extensions()
            .get::<ConnectionSession>()
            .expect("connection session installed");
        let context = &state.session.context;
        completed.push((
            Arc::downgrade(context),
            Arc::downgrade(&context.state().catalog_list().clone()),
        ));
        drop(state);
        drop(client);
    }

    let retained = completed
        .iter()
        .filter(|(context, catalog_list)| {
            context.strong_count() > 0 || catalog_list.strong_count() > 0
        })
        .count();
    assert_eq!(
        retained, 0,
        "{retained} of {CONNECTIONS} completed connections still hold session state"
    );
}

#[tokio::test]
async fn startup_handler_installs_session() {
    let factory = test_factory().await;
    let handler = LakeSoulStartupHandler::new(
        Arc::clone(&factory),
        Arc::new(crate::cancel::CancelRegistry::new()),
        Arc::new(pgwire::api::ConnectionManager::new()),
        crate::limits::ServerLimits::new(crate::limits::Limits::default()),
    );
    let mut client = MockClient::new();
    client
        .metadata_mut()
        .insert(METADATA_USER.to_string(), "lakesoul_user".to_string());
    client
        .metadata_mut()
        .insert(METADATA_DATABASE.to_string(), "default".to_string());

    handler
        .establish_session(&mut client, None)
        .await
        .expect("establish_session");

    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed");
    assert_eq!(state.session.identity.user, "lakesoul_user");
    assert_eq!(state.session.identity.database, "default");
}

const JWT_TEST_SECRET: &str = "server-tests-jwt-secret";

/// A startup handler over a fresh factory with the given authentication.
async fn handler_with_auth(auth: crate::auth::AuthSettings) -> LakeSoulStartupHandler {
    handler_with_ivm_default(auth, false).await
}

async fn handler_with_ivm_default(
    auth: crate::auth::AuthSettings,
    ivm_default: bool,
) -> LakeSoulStartupHandler {
    let meta_client = Arc::new(
        MetaDataClient::from_env()
            .await
            .expect("PostgreSQL required"),
    );
    let factory = PgSessionFactory::new(
        meta_client,
        &lakesoul_datafusion::cli::CoreArgs::from_env(),
        Arc::new(datafusion_postgres::auth::AuthManager::new()),
    )
    .expect("failed to create session factory")
    .with_auth(auth)
    .with_ivm_default(ivm_default);
    LakeSoulStartupHandler::new(
        Arc::new(factory),
        Arc::new(crate::cancel::CancelRegistry::new()),
        Arc::new(pgwire::api::ConnectionManager::new()),
        crate::limits::ServerLimits::new(crate::limits::Limits::default()),
    )
}

fn startup_message(user: &str) -> PgWireFrontendMessage {
    let mut startup = pgwire::messages::startup::Startup::new();
    startup
        .parameters
        .insert(METADATA_USER.to_string(), user.to_string());
    startup
        .parameters
        .insert(METADATA_DATABASE.to_string(), "default".to_string());
    PgWireFrontendMessage::Startup(startup)
}

fn password_message(password: &str) -> PgWireFrontendMessage {
    PgWireFrontendMessage::PasswordMessageFamily(
        pgwire::messages::startup::PasswordMessageFamily::Password(
            pgwire::messages::startup::Password::new(password.to_string()),
        ),
    )
}

fn sent_authentication_ok(client: &MockClient) -> bool {
    client.sent_messages().iter().any(|message| {
        matches!(
            message,
            PgWireBackendMessage::Authentication(
                pgwire::messages::startup::Authentication::Ok
            )
        )
    })
}

fn ends_ready_for_query(client: &MockClient) -> bool {
    matches!(
        client.sent_messages().last(),
        Some(PgWireBackendMessage::ReadyForQuery(_))
    )
}

#[tokio::test]
async fn startup_without_jwt_completes_on_the_startup_message() {
    let handler = handler_with_auth(crate::auth::AuthSettings::default()).await;
    let mut client = MockClient::new();
    handler
        .on_startup(&mut client, startup_message("lakesoul_user"))
        .await
        .expect("an unauthenticated server completes the handshake at once");

    assert!(
        sent_authentication_ok(&client),
        "{:?}",
        client.sent_messages()
    );
    assert!(
        client
            .sent_messages()
            .iter()
            .any(|message| matches!(message, PgWireBackendMessage::BackendKeyData(_))),
        "the client needs its cancel key"
    );
    assert!(
        ends_ready_for_query(&client),
        "{:?}",
        client.sent_messages()
    );
    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed");
    assert_eq!(state.session.identity.user, "lakesoul_user");
    assert_eq!(state.session.identity.database, "default");
}

#[tokio::test]
async fn require_tls_rejects_a_plaintext_startup() {
    let handler =
        handler_with_auth(crate::auth::AuthSettings::default().with_require_tls(true))
            .await;
    let mut client = MockClient::new();
    let error = handler
        .on_startup(&mut client, startup_message("lakesoul_user"))
        .await
        .expect_err("a plaintext startup must be refused");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.severity, "FATAL");
            assert_eq!(info.code, "28000");
            assert!(
                info.message.contains("TLS is required"),
                "unexpected message: {}",
                info.message
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(
        client
            .session_extensions()
            .get::<ConnectionSession>()
            .is_none(),
        "no session may exist for a refused plaintext client"
    );
}

#[tokio::test]
async fn ivm_default_seeds_a_new_connection() {
    let handler =
        handler_with_ivm_default(crate::auth::AuthSettings::default(), true).await;
    let mut client = MockClient::new();
    handler
        .on_startup(&mut client, startup_message("lakesoul_user"))
        .await
        .expect("startup");
    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed");
    let enabled = state
        .session
        .context
        .state()
        .config()
        .options()
        .extensions
        .get::<crate::ivm::IvmSessionConfig>()
        .map(|config| config.enabled);
    assert_eq!(
        enabled,
        Some(true),
        "the deployment default applies to new sessions"
    );

    let handler =
        handler_with_ivm_default(crate::auth::AuthSettings::default(), false).await;
    let mut client = MockClient::new();
    handler
        .on_startup(&mut client, startup_message("lakesoul_user"))
        .await
        .expect("startup");
    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed");
    let enabled = state
        .session
        .context
        .state()
        .config()
        .options()
        .extensions
        .get::<crate::ivm::IvmSessionConfig>()
        .map(|config| config.enabled);
    assert_eq!(
        enabled,
        Some(false),
        "the default remains off without the flag"
    );
}

#[tokio::test]
async fn jwt_startup_asks_for_a_password_before_any_session() {
    let handler =
        handler_with_auth(crate::auth::AuthSettings::jwt(JWT_TEST_SECRET)).await;
    let mut client = MockClient::new();
    handler
        .on_startup(&mut client, startup_message("alice"))
        .await
        .expect("startup");
    assert!(
        matches!(
            client.sent_messages(),
            [PgWireBackendMessage::Authentication(
                pgwire::messages::startup::Authentication::CleartextPassword
            )]
        ),
        "the only reply to Startup is the password request: {:?}",
        client.sent_messages()
    );
    assert!(
        client
            .session_extensions()
            .get::<ConnectionSession>()
            .is_none(),
        "no session may exist before the token is checked"
    );

    let token = crate::auth::mint_token(
        &lakesoul_metadata::JwtServer::new(JWT_TEST_SECRET),
        "alice",
        "team_a",
        std::time::Duration::from_secs(600),
    )
    .expect("mint");
    handler
        .on_startup(&mut client, password_message(&token))
        .await
        .expect("a valid token completes the handshake");
    assert!(
        sent_authentication_ok(&client),
        "{:?}",
        client.sent_messages()
    );
    assert!(
        ends_ready_for_query(&client),
        "{:?}",
        client.sent_messages()
    );
    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed");
    assert_eq!(state.session.identity.user, "alice");
}

/// Authenticates `user` with a token for `group` and returns the session's
/// domain.
async fn authenticated_access(
    auth: crate::auth::AuthSettings,
    user: &str,
    group: &str,
) -> Option<crate::auth::DomainAccess> {
    let handler = handler_with_auth(auth).await;
    let mut client = MockClient::new();
    handler
        .on_startup(&mut client, startup_message(user))
        .await
        .expect("startup");
    let token = crate::auth::mint_token(
        &lakesoul_metadata::JwtServer::new(JWT_TEST_SECRET),
        user,
        group,
        std::time::Duration::from_secs(600),
    )
    .expect("mint");
    handler
        .on_startup(&mut client, password_message(&token))
        .await
        .expect("a valid token completes the handshake");
    client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session installed")
        .session
        .identity
        .access
        .clone()
}

#[tokio::test]
async fn rbac_confines_the_session_to_the_token_group() {
    let access = authenticated_access(
        crate::auth::AuthSettings::jwt(JWT_TEST_SECRET).with_rbac(true),
        "alice",
        "team_a",
    )
    .await;
    assert_eq!(access, Some(crate::auth::DomainAccess::new("team_a")));
}

#[tokio::test]
async fn jwt_without_rbac_leaves_the_session_unconfined() {
    let access = authenticated_access(
        crate::auth::AuthSettings::jwt(JWT_TEST_SECRET),
        "alice",
        "team_a",
    )
    .await;
    assert_eq!(access, None, "authentication alone confines nothing");
}

#[tokio::test]
async fn rbac_refuses_a_session_without_a_domain() {
    let handler = handler_with_auth(
        crate::auth::AuthSettings::jwt(JWT_TEST_SECRET).with_rbac(true),
    )
    .await;
    let mut client = MockClient::new();
    client
        .metadata_mut()
        .insert(METADATA_DATABASE.to_string(), "default".to_string());
    let error = handler
        .establish_session(&mut client, None)
        .await
        .expect_err("domain enforcement must fail closed");
    let info = pgwire::error::ErrorInfo::from(error);
    assert_eq!(info.severity, "FATAL");
    assert!(
        info.message.contains("carries no domain"),
        "{}",
        info.message
    );
    assert!(
        client
            .session_extensions()
            .get::<ConnectionSession>()
            .is_none()
    );
}

#[tokio::test]
async fn jwt_refuses_every_bad_token_with_28p01() {
    let handler =
        handler_with_auth(crate::auth::AuthSettings::jwt(JWT_TEST_SECRET)).await;
    let ours = lakesoul_metadata::JwtServer::new(JWT_TEST_SECRET);
    let ten_minutes = std::time::Duration::from_secs(600);
    let expired = ours
        .create_token(&lakesoul_metadata::Claims {
            sub: "alice".to_string(),
            group: "team_a".to_string(),
            exp: 1_000_000,
        })
        .expect("sign");
    let cases = [
        ("empty password", String::new()),
        ("garbage", "not-a-token".to_string()),
        ("expired", expired),
        (
            "issued to another user",
            crate::auth::mint_token(&ours, "bob", "team_a", ten_minutes).expect("mint"),
        ),
        (
            "signed with another secret",
            crate::auth::mint_token(
                &lakesoul_metadata::JwtServer::new("another-secret"),
                "alice",
                "team_a",
                ten_minutes,
            )
            .expect("mint"),
        ),
    ];
    for (case, password) in cases {
        let mut client = MockClient::new();
        handler
            .on_startup(&mut client, startup_message("alice"))
            .await
            .expect("startup");
        let error = handler
            .on_startup(&mut client, password_message(&password))
            .await
            .expect_err(case);
        let info = pgwire::error::ErrorInfo::from(error);
        assert_eq!(
            (info.severity.as_str(), info.code.as_str()),
            ("FATAL", "28P01"),
            "{case}"
        );
        assert!(
            !sent_authentication_ok(&client),
            "{case}: AuthenticationOk must not be sent"
        );
        assert!(
            client
                .session_extensions()
                .get::<ConnectionSession>()
                .is_none(),
            "{case}: no session may be built"
        );
    }
}

#[tokio::test]
async fn startup_rejects_unsupported_default_isolation() {
    let factory = test_factory().await;
    let handler = LakeSoulStartupHandler::new(
        Arc::clone(&factory),
        Arc::new(crate::cancel::CancelRegistry::new()),
        Arc::new(pgwire::api::ConnectionManager::new()),
        crate::limits::ServerLimits::new(crate::limits::Limits::default()),
    );

    // A startup GUC that promises a stronger isolation level is refused
    // before any session is created, so the client never believes the
    // connection honors it.
    let mut client = MockClient::new();
    client.metadata_mut().insert(
        "default_transaction_isolation".to_string(),
        "serializable".to_string(),
    );
    let error = handler
        .establish_session(&mut client, None)
        .await
        .expect_err("conflicting startup GUC must fail the connection");
    let info = match error {
        pgwire::error::PgWireError::UserError(info) => info,
        other => panic!("unexpected error: {other:?}"),
    };
    assert_eq!(info.severity, "FATAL");
    assert_eq!(info.code, "0A000");

    // The same request hidden inside libpq's `options` string must not
    // slip past the startup check either.
    let mut client = MockClient::new();
    client.metadata_mut().insert(
        "options".to_string(),
        "-c statement_timeout=5 -c default_transaction_isolation=2".to_string(),
    );
    let error = handler
        .establish_session(&mut client, None)
        .await
        .expect_err("conflicting libpq option must fail the connection");
    let info = match error {
        pgwire::error::PgWireError::UserError(info) => info,
        other => panic!("unexpected error: {other:?}"),
    };
    assert_eq!(info.severity, "FATAL");
    assert_eq!(info.code, "0A000");

    // The server's own default stays connectable.
    let mut client = MockClient::new();
    client.metadata_mut().insert(
        "default_transaction_isolation".to_string(),
        "read committed".to_string(),
    );
    client
        .metadata_mut()
        .insert(METADATA_USER.to_string(), "lakesoul_user".to_string());
    client
        .metadata_mut()
        .insert(METADATA_DATABASE.to_string(), "default".to_string());
    handler
        .establish_session(&mut client, None)
        .await
        .expect("read committed default must be accepted");
}

#[tokio::test]
async fn session_scopes_namespaces_as_databases() {
    let factory = test_factory().await;
    let session = factory
        .create_session(
            SessionIdentity {
                user: "user_a".to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session");

    let meta = MetaDataClient::from_env().await.expect("metadata client");
    let expected: std::collections::BTreeSet<String> = meta
        .get_all_namespace()
        .await
        .expect("namespaces")
        .into_iter()
        .map(|namespace| namespace.namespace)
        .collect();
    let state = session.context.state();
    let catalog_list = state.catalog_list();
    let listed = catalog_list.catalog_names();
    assert_eq!(listed.len(), expected.len());
    for namespace in &expected {
        assert!(listed.contains(namespace), "{listed:?} missing {namespace}");
    }

    // The current database is backed by the real catalog with pg_catalog
    // installed; other databases resolve to empty markers.
    assert_eq!(state.config().options().catalog.default_catalog, "default");
    assert_eq!(state.config().options().catalog.default_schema, "public");
    let current = catalog_list.catalog("default").expect("current catalog");
    assert!(current.schema("public").is_some());
    assert!(current.schema("pg_catalog").is_some());
    assert_eq!(current.schema_names(), vec!["pg_catalog", "public"]);

    let others: Vec<_> = listed
        .iter()
        .filter(|name| *name != "default")
        .filter_map(|name| catalog_list.catalog(name))
        .collect();
    for marker in others {
        assert!(marker.schema_names().is_empty());
    }
}

/// psql's `\d` sends the relation oid as a quoted literal
/// (`pg_relation_is_publishable('16495')`), which the upstream oid-only
/// signature cannot coerce.
#[tokio::test]
async fn publishable_shim_accepts_quoted_oid() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    for sql in [
        "SELECT pg_catalog.pg_relation_is_publishable('16495')",
        "SELECT pg_catalog.pg_relation_is_publishable(16495)",
    ] {
        let responses = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
            &router,
            &mut client,
            sql,
        )
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert!(!responses.is_empty(), "{sql}");
    }
}

#[tokio::test]
async fn connections_share_the_factory_catalog_snapshot() {
    let factory = test_factory().await;
    let session = factory
        .create_session(
            SessionIdentity {
                user: "user_a".to_string(),
                database: "default".to_string(),
                access: None,
            },
            &SessionSettings::default(),
        )
        .await
        .expect("create_session");

    assert!(
        Arc::ptr_eq(session.catalog_snapshot(), factory.catalog_snapshot()),
        "connections must share the factory metadata view"
    );
}
/// A statement the server is cancelled out of before it produces any row.
#[tokio::test]
async fn a_cancelled_statement_produces_no_rows_and_does_not_leak() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    let mut responses = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "select 42",
    )
    .await
    .expect("plan the statement");
    // The cancel request arrives after the statement started and before the
    // client reads any row - the case the upstream service cannot handle,
    // because it only guards plan construction.
    assert!(state.cancellation.cancel(), "a statement was in flight");

    let mut stream = query_rows(&mut responses);
    match futures::StreamExt::next(&mut stream).await {
        Some(Err(PgWireError::UserError(info))) => {
            assert_eq!(info.code, "57014");
            assert!(info.message.contains("user request"), "{}", info.message);
        }
        other => panic!("a cancelled statement must report 57014, got {other:?}"),
    }

    // The next statement on the same connection is not affected: cancellation
    // applies to the statement that was in flight.
    let mut responses = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "select 1",
    )
    .await
    .expect("plan the next statement");
    let mut stream = query_rows(&mut responses);
    assert!(
        futures::StreamExt::next(&mut stream).await.is_some(),
        "the connection keeps working after a cancelled statement"
    );
}

/// A statement that outlives `statement_timeout` is interrupted with `57014`.
///
/// Either enforcement point may report it (the upstream service bounds plan
/// construction, this adapter bounds the rows while they stream); what the
/// client observes is the same, and that is what the test pins.
#[tokio::test]
async fn a_statement_timeout_interrupts_a_slow_statement() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        "1".to_string(),
    );
    let router = LakeSoulQueryRouter::new();

    let error = match <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "select count(*) from pg_catalog.pg_class a, pg_catalog.pg_class b, pg_catalog.pg_class c",
    )
    .await
    {
        Err(error) => error,
        Ok(mut responses) => {
            let mut stream = query_rows(&mut responses);
            // Let the deadline pass before the first row is read: reading is
            // what the deadline bounds here, and sleeping keeps the test free
            // of timing guesswork about how long planning took.
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            futures::StreamExt::next(&mut stream)
                .await
                .expect("a query response yields at least one item")
                .expect_err("a statement past its deadline must not yield rows")
        }
    };
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(
                info.message.contains("statement timeout"),
                "{}",
                info.message
            );
        }
        other => panic!("a timed out statement must report 57014, got {other:?}"),
    }
}

/// A `SET statement_timeout` in the same batch applies to the statements that
/// follow it: the hook writes the timeout into the connection metadata, and the
/// next statement's deadline comes from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_set_statement_timeout_bounds_the_next_statement() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();
    HeldRows::install(&state);

    // The statement after the `SET` reads from a source that never yields, so
    // the 1ms deadline is the only thing that can end it, however fast the
    // machine is. Multi-threaded like the server runtime.
    let error = tokio::time::timeout(
        HeldRows::WAIT,
        router.run_statements(
            &mut client,
            "SET statement_timeout = '1ms'; select x from held_rows()".to_string(),
        ),
    )
    .await
    .expect("the deadline ends the statement")
    .expect_err("the statement after the SET must be timed out");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(
                info.message.contains("statement timeout"),
                "{}",
                info.message
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

/// The server-owned execution deadline bounds a statement even when the
/// client sets a longer `statement_timeout`, and returns the slot afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_execution_timeout_cannot_be_relaxed_by_client() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            server_execution_timeout_ms: 1,
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();
    HeldRows::install(&state);
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        "60000".to_string(),
    );

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.run_statements(&mut client, "select x from held_rows()".to_string()),
    )
    .await
    .expect("the server deadline must end the statement")
    .expect_err("a statement past the server deadline must fail");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(
                info.message.contains("statement timeout"),
                "{}",
                info.message
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "the timed-out statement must return its slot"
    );
}

/// Planning happens at Parse, so that phase is its own bounded execution:
/// while it runs the statement is the connection's current one, and when it
/// returns nothing is in flight any more.
#[tokio::test]
async fn parse_is_a_bounded_execution_of_its_own() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "select 42".to_string(), vec![]),
    )
    .await
    .expect("parse");

    assert!(
        !state.cancellation.cancel(),
        "a finished Parse leaves no statement to cancel"
    );
}

/// A row source that holds its statement in flight for good:
/// `select x from held_rows()` signals when the statement first asks it for
/// rows and then never yields one.
///
/// This is the barrier the cancel and timeout tests wait on. Catching a long
/// scan while it streams by polling depends on scheduling (a descheduled poller
/// misses the window) and on how long the scan takes; with this source the
/// statement is provably running when the test acts, and only a cancel or a
/// deadline that wakes the stalled stream can end it.
#[derive(Debug, Clone)]
struct HeldRows {
    schema: datafusion::arrow::datatypes::SchemaRef,
    started: Arc<tokio::sync::Notify>,
}

impl HeldRows {
    /// Bounds every wait on the barrier, so a regression fails instead of
    /// hanging the suite. The whole library suite runs in about two seconds,
    /// so this leaves ample headroom for a loaded CI runner.
    const WAIT: std::time::Duration = std::time::Duration::from_secs(10);

    /// Registers `held_rows()` on the connection's context.
    fn install(state: &ConnectionSession) -> Self {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let held = Self {
            schema: Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
            started: Arc::new(tokio::sync::Notify::new()),
        };
        state
            .session
            .context
            .register_udtf("held_rows", Arc::new(held.clone()));
        held
    }

    /// Waits until a statement is reading from this source.
    async fn started(&self) {
        tokio::time::timeout(Self::WAIT, self.started.notified())
            .await
            .expect("the statement reaches its source");
    }
}

impl datafusion::catalog::TableFunctionImpl for HeldRows {
    fn call_with_args(
        &self,
        _args: datafusion::catalog::TableFunctionArgs,
    ) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        Ok(Arc::new(
            datafusion::catalog::streaming::StreamingTable::try_new(
                Arc::clone(&self.schema),
                vec![Arc::new(self.clone())],
            )?,
        ))
    }
}

impl datafusion::physical_plan::streaming::PartitionStream for HeldRows {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        let started = Arc::clone(&self.started);
        let rows = futures::stream::once(async move {
            // `notify_one` keeps a permit for a waiter that is not there yet,
            // so the test cannot miss the signal.
            started.notify_one();
            std::future::pending::<
                datafusion::error::Result<datafusion::arrow::record_batch::RecordBatch>,
            >()
            .await
        });
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                rows,
            ),
        )
    }
}

/// A cancel request during a batch hits the statement that is being executed
/// and sent, not the last statement of the batch, and the statements after it
/// never run.
///
/// Multi-threaded like the server runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_during_a_batch_hits_the_statement_being_sent() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let cancellation = Arc::clone(&state.cancellation);
    let router = Arc::new(LakeSoulQueryRouter::new());
    let held = HeldRows::install(&state);

    // The first statement stays in flight until the cancel ends it; the `SET`
    // that follows it must never run.
    let batch = "select x from held_rows(); set statement_timeout = '7s'";
    let runner = Arc::clone(&router);
    let batch_task = tokio::spawn(async move {
        let result = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            runner.as_ref(),
            &mut client,
            Query::new(batch.to_string()),
        )
        .await;
        (result, client)
    });

    held.started().await;
    assert!(cancellation.cancel(), "the first statement is in flight");
    // The source never yields, so only the cancel waking the stalled stream
    // can end the batch.
    let (result, client) = tokio::time::timeout(HeldRows::WAIT, batch_task)
        .await
        .expect("the cancel ends the stalled statement")
        .expect("batch task");
    assert_eq!(
        sent_data_rows(&client),
        0,
        "the source never produced a row"
    );

    let error = result.expect_err("a cancelled statement fails the batch");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(info.message.contains("user request"), "{}", info.message);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(
        client.metadata().get(crate::cancel::STATEMENT_TIMEOUT_KEY),
        None,
        "the statements after the cancelled one must not have run"
    );
}

/// The `Execute` of a portal runs one statement: the one the boundary started,
/// and it is over when the Execute returns.
#[tokio::test]
async fn an_execute_leaves_no_statement_in_flight() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "select 1".to_string(), vec![]),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(None, None, vec![], vec![], vec![]),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(None, 0),
    )
    .await
    .expect("execute");

    assert!(
        !state.cancellation.cancel(),
        "the Execute is over: nothing is in flight, and the statement it ran \
         must not be left registered as current"
    );
}

/// An `Execute` of a statement that answers without rows (`SET`, a transaction
/// command) ends the statement it ran: a named portal that keeps such a
/// statement open must not hold the connection's statement slot, or a single
/// prepared `SET` would block every later statement of that connection.
#[tokio::test]
async fn an_execute_without_rows_releases_its_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("p".to_string()),
            "set statement_timeout = '7s'".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("p".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect("execute");

    assert!(
        client
            .metadata()
            .get(crate::cancel::STATEMENT_TIMEOUT_KEY)
            .is_some(),
        "the SET ran"
    );
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "a statement that answered without rows has released its slot"
    );
}

/// An `Execute` that the limit ends must release the portal: a client that does
/// not close it afterwards must not leave the execution - and its distributed
/// stages - alive behind the response the portal still held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_execute_releases_its_portal() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        "100".to_string(),
    );
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("p".to_string()),
            // Streams for far longer than the deadline, and yields between
            // batches, so the deadline is what ends it.
            "select * from pg_catalog.pg_class a, pg_catalog.pg_class b, \
             pg_catalog.pg_class c"
                .to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("p".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");

    let error = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect_err("the deadline must end this Execute");
    assert!(
        matches!(error, PgWireError::UserError(ref info) if info.code == "57014"),
        "unexpected error: {error:?}"
    );
    assert!(
        client.portal_store().get_portal("p").is_none(),
        "an interrupted Execute must not leave the portal holding its stream"
    );
}

/// A `replan_if_stale` failure must still end the execution and release the
/// portal; the `?` that used to return here left the portal holding its slot
/// until Close or disconnect.
#[tokio::test]
async fn a_failed_replan_releases_its_portal_and_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("CREATE TEMP TABLE replan_fail (id INT)".to_string()),
    )
    .await
    .expect("create temp table");

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("s".to_string()),
            "SELECT id FROM replan_fail".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("s".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("DROP TABLE replan_fail".to_string()),
    )
    .await
    .expect("drop temp table");

    let error = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect_err("the stale plan must fail to replan");
    assert!(
        matches!(error, PgWireError::UserError(ref info) if info.code == "42P01"),
        "unexpected error: {error:?}"
    );
    assert!(
        client.portal_store().get_portal("p").is_none(),
        "a failed replan must not leave the portal behind"
    );
    assert!(!state.cancellation.cancel(), "nothing may remain in flight");
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "a failed replan must return its statement slot"
    );
}

/// The same cleanup when the replan is interrupted by the statement deadline
/// before it can fail on its own.
#[tokio::test]
async fn an_interrupted_replan_releases_its_portal_and_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("CREATE TEMP TABLE replan_timeout (id INT)".to_string()),
    )
    .await
    .expect("create temp table");

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("s".to_string()),
            "SELECT id FROM replan_timeout".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("s".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    state.settings.bump();
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        "0".to_string(),
    );

    let error = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect_err("the deadline must interrupt the replan");
    assert!(
        matches!(error, PgWireError::UserError(ref info) if info.code == "57014"),
        "unexpected error: {error:?}"
    );
    assert!(
        client.portal_store().get_portal("p").is_none(),
        "an interrupted replan must not leave the portal behind"
    );
    assert!(!state.cancellation.cancel(), "nothing may remain in flight");
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "an interrupted replan must return its statement slot"
    );
}

/// Replanning after a session setting change must succeed for scans that do
/// not correspond to a catalog table (table functions, recursive CTE work
/// tables, `information_schema`), while still reporting `42P01` when an actual
/// bound table in the same query was dropped.
#[tokio::test]
async fn replan_allows_non_catalog_scans_and_rejects_dropped_tables() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    let non_catalog_cases: &[(&str, &str, Vec<&str>)] = &[
        (
            "gs",
            "SELECT * FROM generate_series(1, 3)",
            vec!["1", "2", "3"],
        ),
        ("rng", "SELECT * FROM range(1, 4)", vec!["1", "2", "3"]),
        (
            "rcte",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            vec!["1", "2", "3"],
        ),
        (
            "infoschema",
            "SELECT count(*) >= 0 FROM information_schema.tables",
            vec!["t"],
        ),
    ];

    for (stmt_name, sql, expected) in non_catalog_cases {
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
            &router,
            &mut client,
            Parse::new(Some((*stmt_name).to_string()), (*sql).to_string(), vec![]),
        )
        .await
        .unwrap_or_else(|e| panic!("parse {stmt_name}: {e:?}"));
        <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            &router,
            &mut client,
            Query::new("SET statement_timeout = '60s'".to_string()),
        )
        .await
        .expect("SET statement_timeout");

        for portal_name in [format!("{stmt_name}_p1"), format!("{stmt_name}_p2")] {
            <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
                &router,
                &mut client,
                Bind::new(
                    Some(portal_name.clone()),
                    Some((*stmt_name).to_string()),
                    vec![],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap_or_else(|e| panic!("bind {portal_name}: {e:?}"));
            let before = sent_data_rows(&client);
            <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
                &router,
                &mut client,
                Execute::new(Some(portal_name.clone()), 0),
            )
            .await
            .unwrap_or_else(|e| panic!("execute {portal_name}: {e:?}"));
            let rows: Vec<Vec<Option<String>>> = client
                .sent_messages()
                .iter()
                .filter_map(|message| match message {
                    PgWireBackendMessage::DataRow(row) => Some(decode_text_row(row)),
                    _ => None,
                })
                .skip(before)
                .collect();
            let expected_rows: Vec<Vec<Option<String>>> = expected
                .iter()
                .map(|value| vec![Some((*value).to_string())])
                .collect();
            assert_eq!(rows, expected_rows, "unexpected rows for {portal_name}");
        }
    }

    // A query joining a table function with an actual table still reports 42P01
    // when that bound table is dropped.
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("CREATE TEMP TABLE replan_joined (id INT)".to_string()),
    )
    .await
    .expect("create temp table");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("joined".to_string()),
            "SELECT g.value, t.id FROM generate_series(1, 2) AS g(value) JOIN replan_joined t ON true".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse joined");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p_joined".to_string()),
            Some("joined".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind joined");
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("DROP TABLE replan_joined".to_string()),
    )
    .await
    .expect("drop temp table");

    let error = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p_joined".to_string()), 0),
    )
    .await
    .expect_err("dropped bound table must fail to replan");
    assert!(
        matches!(error, PgWireError::UserError(ref info) if info.code == "42P01"),
        "unexpected error: {error:?}"
    );
    assert!(client.portal_store().get_portal("p_joined").is_none());
    assert!(!state.cancellation.cancel());
    assert!(state.cancellation.begin_statement(None, None).is_ok());
}

/// A suspended portal still holds rows, so it keeps the statement's slot: a
/// client cannot park results and run more statements than its limit allows.
#[tokio::test]
async fn a_suspended_portal_holds_its_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        crate::limits::Limits {
            max_queries_per_user: 1,
            ..Default::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("s".to_string()),
            "select * from pg_catalog.pg_class".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("s".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    // One row suspends the portal, with the rest of its result still to fetch.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 1),
    )
    .await
    .expect("first fetch");
    assert_eq!(sent_data_rows(&client), 1);

    let refused = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "select 1".to_string(), vec![]),
    )
    .await
    .expect_err("the suspended portal still holds the user's only slot");
    match refused {
        PgWireError::UserError(info) => assert_eq!(info.code, "53400"),
        other => panic!("unexpected error: {other:?}"),
    }

    // Closing the portal ends the statement and returns the slot.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_close(
        &router,
        &mut client,
        Close::new(TARGET_TYPE_BYTE_PORTAL, Some("p".to_string())),
    )
    .await
    .expect("close");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "select 1".to_string(), vec![]),
    )
    .await
    .expect("the slot returns with the portal");

    assert!(!state.cancellation.cancel(), "nothing is in flight");
}

/// Resuming a portal does not end its statement: every page keeps the slot, and
/// whatever ends the result returns it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_portal_keeps_its_slot_until_its_result_ends() {
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    for ending in ["drain", "drain and execute again", "close", "result limit"] {
        let mut client = MockClient::new();
        let limits = Limits {
            max_queries_per_user: 1,
            max_result_rows: if ending == "result limit" { 2 } else { 0 },
            ..Limits::default()
        };
        let state =
            attach_session_with_limits(&factory, &mut client, "user_a", limits).await;
        router
            .on_parse(&mut client, unnamed_parse(THREE_ROWS))
            .await
            .expect("parse");
        router
            .on_bind(&mut client, unnamed_bind())
            .await
            .expect("bind");
        for page in 1..=2 {
            router
                .on_execute(&mut client, Execute::new(None, 1))
                .await
                .expect("a page");
            assert_eq!(sent_data_rows(&client), page);
            assert!(
                state.cancellation.begin_statement(None, None).is_err(),
                "{ending}: page {page} gave the slot back"
            );
        }
        let rest = Execute::new(None, 0);
        match ending {
            "close" => router
                .on_close(&mut client, Close::new(TARGET_TYPE_BYTE_PORTAL, None))
                .await
                .expect("close"),
            "result limit" => {
                router
                    .on_execute(&mut client, rest)
                    .await
                    .expect_err("the third row passes the result limit");
            }
            _ => {
                router
                    .on_execute(&mut client, rest)
                    .await
                    .expect("the last page");
                if ending != "drain" {
                    router
                        .on_execute(&mut client, Execute::new(None, 0))
                        .await
                        .expect("a finished portal has no more rows");
                }
                assert_eq!(sent_data_rows(&client), 3, "{ending}");
            }
        }
        state
            .cancellation
            .begin_statement(None, None)
            .unwrap_or_else(|error| panic!("{ending} kept the slot: {error}"));
    }
}

/// The look-ahead keeps a `Close` only if it can have an effect: that is
/// decided before the `Execute`, by everything the connection keeps per name.
#[tokio::test]
async fn a_close_has_an_effect_on_what_the_connection_keeps() {
    const PORTAL: u8 = TARGET_TYPE_BYTE_PORTAL;
    const STATEMENT: u8 = TARGET_TYPE_BYTE_STATEMENT;
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let some = |name: &str| Some(name.to_string());
    for (name, sql) in [
        ("rows", "select 1"),
        ("declare", "declare c cursor for select 1"),
        ("empty", ""),
    ] {
        let parse = Parse::new(some(name), sql.to_string(), vec![]);
        router.on_parse(&mut client, parse).await.expect("parse");
        let bind = Bind::new(some(name), some(name), vec![], vec![], vec![]);
        router.on_bind(&mut client, bind).await.expect("bind");
    }
    let portal =
        |client: &MockClient, name: &str| match client.portal_store().get_portal(name) {
            Some(pgwire::api::store::Entry::Value(portal)) => portal,
            _ => panic!("no portal {name}"),
        };
    let rows = portal(&client, "rows");
    let declare = portal(&client, "declare");
    let check = |client: &MockClient, running, cases: &[(u8, Option<&str>, bool)]| {
        for &(target_type, name, expected) in cases {
            let close = Close::new(target_type, name.map(str::to_string));
            assert_eq!(
                state.can_close(client, running, &close),
                expected,
                "{} {name:?}",
                char::from(target_type)
            );
        }
    };
    check(
        &client,
        &rows,
        &[
            (PORTAL, Some("rows"), true),
            (PORTAL, Some("empty"), true),
            (STATEMENT, Some("rows"), true),
            (STATEMENT, Some("empty"), true),
            (PORTAL, None, false),
            (STATEMENT, None, false),
            (PORTAL, Some("missing"), false),
            (STATEMENT, Some("missing"), false),
            (PORTAL, Some("c"), false),
        ],
    );
    check(
        &client,
        &declare,
        &[(PORTAL, Some("c"), true), (STATEMENT, Some("c"), false)],
    );
    router
        .on_parse(&mut client, unnamed_parse("select 1"))
        .await
        .expect("parse");
    router
        .on_bind(&mut client, unnamed_bind())
        .await
        .expect("bind");
    check(
        &client,
        &rows,
        &[(PORTAL, None, true), (STATEMENT, None, true)],
    );

    // A portal outlives its statement, and running it records the statement's
    // identity again although pgwire no longer has the statement.
    let close = || Close::new(STATEMENT, some("rows"));
    router.on_close(&mut client, close()).await.expect("close");
    check(&client, &declare, &[(STATEMENT, Some("rows"), false)]);
    check(&client, &rows, &[(STATEMENT, Some("rows"), true)]);
    router
        .on_execute(&mut client, Execute::new(some("rows"), 0))
        .await
        .expect("execute");
    assert!(client.portal_store().get_statement("rows").is_none());
    check(&client, &declare, &[(STATEMENT, Some("rows"), true)]);
    router.on_close(&mut client, close()).await.expect("close");
    check(&client, &declare, &[(STATEMENT, Some("rows"), false)]);
}

/// A connection whose unnamed portal is suspended after its first row and holds
/// the only slot. A named portal `p` is bound but has not run. With `in_block`,
/// this happens in an explicit block and `Sync` has passed.
async fn suspended_at_one_slot(
    factory: &PgSessionFactory,
    router: &LakeSoulQueryRouter,
    in_block: bool,
) -> (TrackingClient, Arc<ConnectionSession>) {
    let mut mock = MockClient::new();
    let limits = Limits {
        max_queries_per_user: 1,
        ..Limits::default()
    };
    let state = attach_session_with_limits(factory, &mut mock, "user_a", limits).await;
    let mut client = TrackingClient::new(mock);
    if in_block {
        router
            .on_query(&mut client, Query::new("begin".to_string()))
            .await
            .expect("begin");
    }
    router
        .on_parse(&mut client, unnamed_parse(THREE_ROWS))
        .await
        .expect("parse");
    let named = Bind::new(Some("p".to_string()), None, vec![], vec![], vec![]);
    for bind in [named, unnamed_bind()] {
        router.on_bind(&mut client, bind).await.expect("bind");
    }
    expect_next_row(router, &mut client, "1").await;
    if in_block {
        router
            .on_sync(&mut client, PgSync::new())
            .await
            .expect("sync");
    }
    (client, state)
}

/// Fetches one row from the unnamed portal and checks which one it is.
async fn expect_next_row(
    router: &LakeSoulQueryRouter,
    client: &mut TrackingClient,
    expected: &str,
) {
    router
        .on_execute(client, Execute::new(None, 1))
        .await
        .expect("the unnamed portal has another row");
    let row = client
        .inner
        .sent_messages()
        .iter()
        .rev()
        .find_map(|message| match message {
            PgWireBackendMessage::DataRow(row) => Some(row.data.to_vec()),
            _ => None,
        })
        .expect("a row was sent");
    // One text column: its length, then its value.
    assert_eq!(row[4..], *expected.as_bytes());
}

fn assert_refused<T: std::fmt::Debug>(case: &str, result: PgWireResult<T>) {
    match result {
        Err(PgWireError::UserError(info)) => assert_eq!(info.code, "53400", "{case}"),
        other => panic!("{case} must be refused at the limit: {other:?}"),
    }
}

/// `Parse` and the `Execute` of another portal do not replace the unnamed
/// portal. At the limit they are refused, and neither its slot nor its position
/// changes. `Close` needs no slot and lets them run.
///
/// The connection loop, which would turn the error into a failed transaction,
/// is not part of this test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_request_leaves_the_suspended_unnamed_portal_alone() {
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    for in_block in [false, true] {
        let (mut client, state) =
            suspended_at_one_slot(&factory, &router, in_block).await;
        let other = || Execute::new(Some("p".to_string()), 0);
        let next = || Parse::new(Some("next".to_string()), "select 1".into(), vec![]);

        assert_refused("Parse", router.on_parse(&mut client, next()).await);
        assert_refused("Execute", router.on_execute(&mut client, other()).await);
        assert_eq!(
            state.cancellation.portal_count(),
            1,
            "only the unnamed portal"
        );
        assert_refused("slot", state.cancellation.begin_statement(None, None));
        expect_next_row(&router, &mut client, "2").await;
        assert_refused("Parse", router.on_parse(&mut client, next()).await);

        router
            .on_close(&mut client, Close::new(TARGET_TYPE_BYTE_PORTAL, None))
            .await
            .expect("Close needs no slot");
        router
            .on_parse(&mut client, next())
            .await
            .expect("Parse after Close");
        router
            .on_execute(&mut client, other())
            .await
            .expect("Execute after Close");
    }
}

/// A simple `Query` with a statement replaces the unnamed portal, so it can use
/// that portal's slot: a client can always send `ROLLBACK`. A ping leaves the
/// portal alone. So does a text that is refused for its length, because nobody
/// has looked whether it has a statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_simple_query_takes_the_slot_of_the_unnamed_portal() {
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    for sql in ["select 1", "rollback"] {
        let (mut client, state) = suspended_at_one_slot(&factory, &router, true).await;
        router
            .on_query(&mut client, Query::new(sql.to_string()))
            .await
            .unwrap_or_else(|error| panic!("{sql} is locked out: {error}"));
        router
            .on_execute(&mut client, Execute::new(None, 1))
            .await
            .expect_err("the unnamed portal is gone");
        assert_eq!(state.transaction.lock().is_none(), sql == "rollback");
    }

    let (mut client, _state) = suspended_at_one_slot(&factory, &router, true).await;
    for ping in ["", " ; ", "-- ping"] {
        router
            .on_query(&mut client, Query::new(ping.to_string()))
            .await
            .unwrap_or_else(|error| panic!("{ping:?} is locked out: {error}"));
    }
    expect_next_row(&router, &mut client, "2").await;
    let long = "x".repeat(9000);
    for sql in [
        format!("-- {long}"),
        format!("select 1 -- {long}"),
        " ".repeat(9000),
    ] {
        let refused = router.on_query(&mut client, Query::new(sql)).await;
        assert_refused("a long text", refused);
        // The connection loop does this after an error.
        client.set_state(PgWireConnectionState::ReadyForQuery);
    }
    expect_next_row(&router, &mut client, "3").await;
}

/// A simple `Query` that is refused for another reason closes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_simple_query_keeps_an_unnamed_portal_without_a_slot() {
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    let (mut client, state) = suspended_at_one_slot(&factory, &router, true).await;
    router
        .on_bind(&mut client, unnamed_bind())
        .await
        .expect("the new binding returns the slot");
    router
        .on_execute(&mut client, Execute::new(Some("p".to_string()), 1))
        .await
        .expect("the named portal takes it");

    let query = Query::new("select 1".to_string());
    assert_refused("Query", router.on_query(&mut client, query).await);
    client.set_state(PgWireConnectionState::ReadyForQuery);
    let named = state.cancellation.execution_for("p");
    assert!(named.is_some_and(|execution| execution.holds_permit()));
    router
        .on_close(
            &mut client,
            Close::new(TARGET_TYPE_BYTE_PORTAL, Some("p".to_string())),
        )
        .await
        .expect("close");
    expect_next_row(&router, &mut client, "1").await;
}

/// A statement the server cancels must give its slot back: otherwise a
/// connection would be stuck at its own limit until it disconnects.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_statement_does_not_keep_its_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        crate::limits::Limits {
            max_queries_per_user: 1,
            ..Default::default()
        },
    )
    .await;
    let cancellation = Arc::clone(&state.cancellation);
    let router = Arc::new(LakeSoulQueryRouter::new());
    let held = HeldRows::install(&state);

    // The statement holds the connection's only slot until it is cancelled.
    let runner = Arc::clone(&router);
    let batch_task = tokio::spawn(async move {
        let result = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            runner.as_ref(),
            &mut client,
            Query::new("select x from held_rows()".to_string()),
        )
        .await;
        (result, client)
    });
    held.started().await;
    assert!(cancellation.cancel(), "a statement is in flight");
    let (result, mut client) = tokio::time::timeout(HeldRows::WAIT, batch_task)
        .await
        .expect("the cancel ends the stalled statement")
        .expect("batch task");
    assert!(result.is_err(), "the cancelled statement fails the batch");
    assert_eq!(
        sent_data_rows(&client),
        0,
        "the source never produced a row"
    );

    // The slot came back with the cancelled statement.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "select 1".to_string(), vec![]),
    )
    .await
    .expect("the connection is not stuck at its limit");
}

/// An `Execute` for a portal that does not exist must not register anything: a
/// long-lived connection sending such messages must not grow the state it keeps
/// per statement.
#[tokio::test]
async fn an_execute_of_an_unknown_portal_registers_nothing() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    for index in 0..64 {
        let name = format!("missing-{index}");
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
            &router,
            &mut client,
            Execute::new(Some(name), 0),
        )
        .await
        .expect_err("the portal does not exist");
    }

    assert_eq!(
        state.cancellation.portal_count(),
        0,
        "no statement may be kept for portals that do not exist"
    );
    assert!(!state.cancellation.cancel());
}

/// A suspended extended-protocol portal is resumed by pgwire itself, without
/// going through this handler; the resumed fetch is a new execution, so it must
/// not be killed by the deadline of the execution that suspended it.
#[tokio::test]
async fn a_suspended_portal_resumes_after_its_deadline_has_passed() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        "60".to_string(),
    );
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            None,
            "select * from pg_catalog.pg_class limit 200".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(None, None, vec![], vec![], vec![]),
    )
    .await
    .expect("bind");
    // One row suspends the portal.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(None, 1),
    )
    .await
    .expect("first fetch");
    let first = sent_data_rows(&client);
    assert_eq!(first, 1, "the first fetch returns the requested row");

    // The portal stays suspended past both the idle gap and the deadline.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    // Resuming it is a new execution: it returns rows instead of the timeout
    // the suspended execution would have left behind.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(None, 0),
    )
    .await
    .expect("resumed fetch");
    assert!(
        !client
            .sent_messages()
            .iter()
            .any(|message| matches!(message, PgWireBackendMessage::ErrorResponse(_))),
        "a resumed fetch must not inherit the previous execution's deadline"
    );
    assert!(
        sent_data_rows(&client) > first,
        "the resumed fetch must produce the remaining rows"
    );
}

fn sent_data_rows(client: &MockClient) -> usize {
    client
        .sent_messages()
        .iter()
        .filter(|message| matches!(message, PgWireBackendMessage::DataRow(_)))
        .count()
}

/// A batch is bounded statement by statement: the deadline of an earlier
/// statement is captured before a later `SET statement_timeout` clears it, and
/// each statement's rows are read under their own limit.
#[tokio::test]
async fn every_statement_of_a_batch_gets_its_own_deadline() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    // From here on the deadline only passes when the test advances the clock:
    // planning, however slow the machine, cannot use it up. Paused after the
    // session exists, so connecting to the metadata database runs on real time.
    tokio::time::pause();
    let timeout = std::time::Duration::from_secs(60);
    client.metadata_mut().insert(
        crate::cancel::STATEMENT_TIMEOUT_KEY.to_string(),
        timeout.as_millis().to_string(),
    );
    let router = LakeSoulQueryRouter::new();

    let mut responses = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "select 1; set statement_timeout = 0",
    )
    .await
    .expect("plan the batch");
    assert_eq!(responses.len(), 2, "one response per statement");

    // The `SET` cleared the connection's timeout, but the first statement was
    // already bounded by the value in force when it started.
    assert_eq!(
        client.metadata().get(crate::cancel::STATEMENT_TIMEOUT_KEY),
        None,
        "the SET applied to the connection"
    );
    tokio::time::advance(timeout + std::time::Duration::from_secs(1)).await;
    let mut stream = query_rows(&mut responses);
    match futures::StreamExt::next(&mut stream).await {
        Some(Err(PgWireError::UserError(info))) => {
            assert_eq!(info.code, "57014");
            assert!(
                info.message.contains("statement timeout"),
                "{}",
                info.message
            );
        }
        other => panic!("the first statement kept its own deadline, got {other:?}"),
    }
}

/// The transaction hook reads the client's status once per statement, so every
/// statement's transitions must reach the client before the next statement of
/// the batch runs.
///
/// - `ROLLBACK; SELECT 1` starting from the aborted status must execute the
///   SELECT: the hook gates statements against the status it reads, and a
///   stale pre-ROLLBACK status would reject the SELECT with `25P02`.
/// - `COMMIT; BEGIN` must end the batch inside the transaction the `BEGIN`
///   opened: a stale post-COMMIT status would make the hook treat the BEGIN as
///   a nested one and begin nothing.
///
/// The test starts from the status a real server's error path leaves behind
/// (pgwire derives it from the client's status after reporting a failed
/// statement), because the router is driven directly here.
#[tokio::test]
async fn a_batch_persists_transaction_transitions_between_statements() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    // What pgwire's error handling leaves behind after a failed statement: the
    // current status derived to its error state.
    client.set_transaction_status(TransactionStatus::Error);

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("rollback; select 1".to_string()),
    )
    .await
    .expect("the ROLLBACK must end the aborted transaction and let SELECT run");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Idle,
        "ROLLBACK; SELECT 1 leaves the connection idle"
    );

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("commit; begin".to_string()),
    )
    .await
    .expect("commit ends nothing and begin opens a transaction");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Transaction,
        "the batch's BEGIN opened a transaction"
    );
}

/// pgwire reports a failing statement against the client's transaction
/// status, so the status the statements that already ran left behind must
/// reach the client before the error is reported: an error after a `COMMIT`
/// in the same batch must not resurrect the transaction the `COMMIT` ended
/// as failed.
#[tokio::test]
async fn a_failed_statement_reports_the_status_the_batch_left_behind() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    // The connection enters the next batch inside a transaction; the
    // transaction hook answers `BEGIN` from the client's status, so that
    // status must really be there.
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("begin".to_string()),
    )
    .await
    .expect("begin");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Transaction,
        "the batch's status reaches the client when the batch is over"
    );

    // The `COMMIT` ends the transaction, the missing table fails the batch.
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("commit; select * from missing_table_xyz".to_string()),
    )
    .await
    .expect_err("the missing table fails the batch");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Idle,
        "the `COMMIT`'s status must reach the client before the error is reported"
    );
}

/// SQL `CLOSE` removes a portal without a protocol `Close` message, so the
/// cursor hook must also forget the statement the closed portal kept in the
/// cancellation map.
#[tokio::test]
async fn a_sql_close_forgots_the_portal_s_statement() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(Some("stmt".to_string()), "select 1".to_string(), vec![]),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("stmt".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect("execute");
    assert_eq!(
        state.cancellation.portal_count(),
        1,
        "the executed portal keeps its statement"
    );

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("close p".to_string()),
    )
    .await
    .expect("close");
    assert_eq!(
        state.cancellation.portal_count(),
        0,
        "the SQL close must forget the portal's statement"
    );
}

/// `CLOSE ALL` covers every portal: none of them may keep a statement.
#[tokio::test]
async fn a_sql_close_all_forgots_every_portal_s_statement() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(Some("stmt".to_string()), "select 1".to_string(), vec![]),
    )
    .await
    .expect("parse");
    for portal in ["p1", "p2"] {
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
            &router,
            &mut client,
            Bind::new(
                Some(portal.to_string()),
                Some("stmt".to_string()),
                vec![],
                vec![],
                vec![],
            ),
        )
        .await
        .expect("bind");
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
            &router,
            &mut client,
            Execute::new(Some(portal.to_string()), 0),
        )
        .await
        .expect("execute");
    }
    assert_eq!(
        state.cancellation.portal_count(),
        2,
        "both portals keep their statements"
    );

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("close all".to_string()),
    )
    .await
    .expect("close all");
    assert_eq!(
        state.cancellation.portal_count(),
        0,
        "CLOSE ALL must forget every portal's statement"
    );
}

/// A portal's result is what its current `Bind` fetches: re-binding the name
/// starts a new result, and the rows the previous one produced are not charged
/// against it. Without the bind boundary the second result would be refused by
/// a limit the first one had already spent.
#[tokio::test]
async fn rebinding_a_portal_starts_the_result_limit_over() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_result_rows: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("stmt".to_string()),
            "select x from generate_series(1, 1) as g(x)".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");

    for fetch in 1..=2 {
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
            &router,
            &mut client,
            Bind::new(
                Some("p".to_string()),
                Some("stmt".to_string()),
                vec![],
                vec![],
                vec![],
            ),
        )
        .await
        .expect("bind");
        <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
            &router,
            &mut client,
            Execute::new(Some("p".to_string()), 0),
        )
        .await
        .unwrap_or_else(|error| {
            panic!("fetch {fetch} must stay inside the result limit: {error}")
        });
    }
    assert_eq!(
        state.cancellation.portal_count(),
        1,
        "the last binding is the one the portal keeps"
    );
}

/// Replacing a suspended portal under the same name gives its slot back: a
/// `Bind` drops the result the old portal was fetching, so the statement
/// behind it is over even if the replacement is never executed.
#[tokio::test]
async fn rebinding_a_suspended_portal_releases_its_slot() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("stmt".to_string()),
            "select x from generate_series(1, 10) as g(x)".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("stmt".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    // One row per fetch: the portal suspends with the rest of its result
    // still to fetch, and keeps the connection's only slot.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 1),
    )
    .await
    .expect("execute");
    assert!(
        state.cancellation.begin_statement(None, None).is_err(),
        "the suspended portal holds the slot"
    );

    // The same name bound again replaces the portal: the replaced statement
    // ends and its slot returns.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("stmt".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("rebind");
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "the replaced portal must not keep holding the slot"
    );
}

/// A cancel request received while the untrusted query text is still being
/// parsed must reach the statement it targets: the batch's current execution
/// is created before `split_statements` parses the text, so the request is
/// not discarded and no statement of the batch runs on its behalf.
///
/// Needs a multi-thread runtime: the batch task must be parsing while the
/// canceller runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_received_while_parsing_stops_the_whole_batch() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let cancellation = Arc::clone(&state.cancellation);
    let router = Arc::new(LakeSoulQueryRouter::new());

    // A batch whose text takes far longer to parse than any of its statements
    // takes to run: the first statement is trivial, so a cancel that reaches
    // the connection within the parse can only be answered by the
    // registration that precedes the parse.
    let batch = "select 1; ".repeat(60_000) + "select 2";
    let runner = Arc::clone(&router);
    let batch_task = tokio::spawn(async move {
        let result = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            runner.as_ref(),
            &mut client,
            Query::new(batch),
        )
        .await;
        (result, client)
    });

    // The statement is registered before parsing starts, so this lands while
    // the parse is still running.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(
        cancellation.cancel(),
        "the batch must have a statement in flight while it parses"
    );
    let (result, client) = batch_task.await.expect("batch task");

    let error = result.expect_err("a batch cancelled during its parse fails");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(info.message.contains("user request"), "{}", info.message);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(
        sent_data_rows(&client),
        0,
        "no statement of a batch cancelled during its parse may produce rows"
    );
}

/// The same parse-window cancel as above, but the first statement is a `SET`,
/// which completes without producing rows: the pre-fired limit must stop it
/// before its side effect reaches the session, not merely fail the batch
/// afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_received_while_parsing_prevents_the_first_set_from_taking_effect() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let cancellation = Arc::clone(&state.cancellation);
    let router = Arc::new(LakeSoulQueryRouter::new());

    // The first statement is the side effect; the text after it only makes
    // the parse outlast the cancel, so the token fires before the `SET` runs.
    let batch = format!(
        "set statement_timeout = '99s'; {}",
        "select 1; ".repeat(60_000)
    );
    let runner = Arc::clone(&router);
    let batch_task = tokio::spawn(async move {
        let result = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            runner.as_ref(),
            &mut client,
            Query::new(batch),
        )
        .await;
        (result, client)
    });

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(
        cancellation.cancel(),
        "the batch must have a statement in flight while it parses"
    );
    let (result, client) = batch_task.await.expect("batch task");

    let error = result.expect_err("a batch cancelled during its parse fails");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(info.message.contains("user request"), "{}", info.message);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(
        client.metadata().get(crate::cancel::STATEMENT_TIMEOUT_KEY),
        None,
        "the cancelled statement's side effect must not have taken effect"
    );
}

/// The registration covers reading the text, not only parsing it: a batch that
/// opens with a long run of whitespace is scanned (`is_empty_query`) before its
/// first statement exists, and a cancel request that arrives during that scan
/// must not be discarded - the `set` at the end must not take effect.
///
/// The prefix is sized so that the scan, not the parse, is what is still
/// running when the cancel below arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_received_while_the_text_is_scanned_prevents_the_first_set() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let cancellation = Arc::clone(&state.cancellation);
    let router = Arc::new(LakeSoulQueryRouter::new());

    // Whitespace before the `SET` and nothing else: scanning it costs time,
    // and the statement is at the end, where the scan finds it.
    let batch = format!("{}set statement_timeout = '99s'", " ".repeat(8_000_000));
    let runner = Arc::clone(&router);
    let batch_task = tokio::spawn(async move {
        let result = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            runner.as_ref(),
            &mut client,
            Query::new(batch),
        )
        .await;
        (result, client)
    });

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(
        cancellation.cancel(),
        "the batch must have a statement in flight while its text is scanned"
    );
    let (result, client) = batch_task.await.expect("batch task");

    let error = result.expect_err("a batch cancelled during its scan fails");
    match error {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, "57014");
            assert!(info.message.contains("user request"), "{}", info.message);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(
        client.metadata().get(crate::cancel::STATEMENT_TIMEOUT_KEY),
        None,
        "the cancelled statement's side effect must not have taken effect"
    );
}

/// A batch that carries no statement at all - only separators - registers a
/// statement before its text is read and gives it up again: it answers the
/// empty query and leaves the connection's slot free for what runs next.
#[tokio::test]
async fn a_batch_with_no_statement_gives_its_registration_back() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = Arc::new(LakeSoulQueryRouter::new());

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        router.as_ref(),
        &mut client,
        Query::new(";;  ;".to_string()),
    )
    .await
    .expect("a batch with no statement answers");

    assert!(
        client.sent_messages().iter().any(|message| matches!(
            message,
            PgWireBackendMessage::EmptyQueryResponse(_)
        )),
        "an empty query is answered as one"
    );
    assert_eq!(sent_data_rows(&client), 0);
    assert!(
        state.cancellation.begin_statement(None, None).is_ok(),
        "the registration the batch took before reading its text is given back"
    );
}

/// A request that carries no statement runs no work, so the statement quota
/// must not turn its empty answer into an error: with the user's only slot held
/// by a portal suspended with rows still to fetch, an empty query still answers
/// as one - and a statement still reports the refusal.
#[tokio::test]
async fn an_empty_query_is_not_refused_by_the_statement_quota() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        crate::limits::Limits {
            max_queries_per_user: 1,
            ..Default::default()
        },
    )
    .await;
    let router = LakeSoulQueryRouter::new();

    // The user's only slot: a portal suspended with rows still to fetch.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(
            Some("s".to_string()),
            "select * from pg_catalog.pg_class".to_string(),
            vec![],
        ),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("s".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 1),
    )
    .await
    .expect("first fetch");
    assert_eq!(sent_data_rows(&client), 1);

    for empty in ["", ";", "  ;  ", "  \n\t  "] {
        let before = client.sent_messages().len();
        <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            &router,
            &mut client,
            Query::new(empty.to_string()),
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "{empty:?} carries no statement, so the quota cannot refuse it: {error:?}"
            )
        });
        let sent = &client.sent_messages()[before..];
        assert!(
            sent.iter().any(|message| matches!(
                message,
                PgWireBackendMessage::EmptyQueryResponse(_)
            )),
            "{empty:?} is answered as an empty query: {sent:?}"
        );
        assert_eq!(sent_data_rows(&client), 1, "no statement ran");
    }

    // The empty queries neither took a slot of their own nor gave the held one
    // back: a statement still reports the refusal.
    let refused = <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("select 1".to_string()),
    )
    .await
    .expect_err("a statement is refused while the only slot is held");
    match refused {
        PgWireError::UserError(info) => assert_eq!(info.code, "53400"),
        other => panic!("unexpected error: {other:?}"),
    }
}

/// A cancel request reaches the connection it addresses - and only that one.
#[tokio::test]
async fn a_cancel_request_reaches_the_connection_it_addresses() {
    let factory = test_factory().await;
    let registry = Arc::new(crate::cancel::CancelRegistry::new());
    let handler = Arc::new(super::LakeSoulStartupHandler::new(
        Arc::clone(&factory),
        Arc::clone(&registry),
        Arc::new(pgwire::api::ConnectionManager::new()),
        crate::limits::ServerLimits::new(crate::limits::Limits::default()),
    ));
    let mut client = MockClient::new();
    client
        .metadata_mut()
        .insert(METADATA_USER.to_string(), "user_a".to_string());
    client
        .metadata_mut()
        .insert(METADATA_DATABASE.to_string(), "default".to_string());
    handler
        .establish_session(&mut client, None)
        .await
        .expect("install the connection");
    let (pid, secret_key) = client.pid_and_secret_key();

    let state = client
        .session_extensions()
        .get::<ConnectionSession>()
        .expect("connection session");
    let execution = state
        .cancellation
        .begin_statement(None, None)
        .expect("statement admitted");
    let token = execution.token();
    assert!(
        !registry.cancel(pid, b"a-different-key"),
        "a wrong secret key must not cancel anything"
    );
    assert!(
        !token.is_cancelled(),
        "a cancel request with the wrong key must not reach the statement"
    );
    assert!(
        registry.cancel(pid, &secret_key.to_bytes()),
        "the connection is registered under its own pid and key"
    );
    assert!(
        token.is_cancelled(),
        "a cancel request reaches the statement of the connection it addresses"
    );
}

fn query_rows(responses: &mut [Response]) -> &mut SendableRowStream {
    match responses.first_mut().expect("one response") {
        Response::Query(query) => &mut query.data_rows,
        other => panic!("expected a query response, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// pgvector
// ---------------------------------------------------------------------------

/// The `FLOAT[]` value [`setup_vector_table`] writes for `value`; the SQL
/// insert computes the same expression.
fn generated_vector(value: i64) -> [f32; 8] {
    [
        (value as f64).sin() as f32,
        (value as f64).cos() as f32,
        // Same arithmetic as the insert: f64, then narrowed to the stored
        // Float32 (an f32 product would round differently).
        (value as f64 * 0.1) as f32,
        0.5,
        -0.5,
        1.0,
        -1.0,
        // Strictly increasing in `value`: the sin/cos and `value * 0.1`
        // terms are symmetric around a query on the corpus, so without this
        // the nearest rows would tie to within f32 noise.
        (value as f64 * 0.01) as f32,
    ]
}

/// The pgvector text form of a vector (`[1,2,3]`).
fn vector_text(values: &[f32]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn vector_norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|value| (*value as f64) * (*value as f64))
        .sum::<f64>()
        .sqrt()
}

fn l2_distance(left: &[f32], right: &[f32]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(a, b)| (*a as f64 - *b as f64).powi(2))
        .sum::<f64>()
        .sqrt()
}

/// The exact `<->`-nearest rows of the generated corpus.
///
/// Asserts that the corpus separates the requested prefix, so the expected
/// order is unambiguous (the generated vectors are symmetric around the
/// query, so a perturbed query is used).
fn exact_top_k(query: &[f32], k: usize, rows: i64) -> Vec<i64> {
    let mut scored: Vec<(f64, i64)> = (0..rows)
        .map(|id| (l2_distance(&generated_vector(id), query), id))
        .collect();
    scored.sort_by(|left, right| left.0.partial_cmp(&right.0).unwrap());
    // Every consecutive pair of the prefix (and the row after it) must be
    // separated, or the expected order is not well defined.
    for window in scored.windows(2).take(k) {
        let gap = window[1].0 - window[0].0;
        assert!(
            gap > 1e-5,
            "the corpus must separate every top-{k} row: {gap} in {scored:?}"
        );
    }
    scored.into_iter().take(k).map(|(_, id)| id).collect()
}

/// A query vector that is not one of the generated rows and is not the
/// mirror point of the corpus: `generated_vector(7)` sits exactly between the
/// `value * 0.1` and `value * 0.01` terms of mirror rows (`i` and `14 - i`),
/// so those components are moved off the midpoint.
fn perturbed_query() -> [f32; 8] {
    let mut query = generated_vector(7);
    query[2] += 0.03;
    query[3] += 0.13;
    query[5] -= 0.07;
    query[7] -= 0.015;
    query
}

/// Table creation leaves vector maintenance automatic and persists no legacy
/// policy switch; only `index_maintenance=off` opts a table out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_table_defaults_to_automatic_vector_maintenance() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("pg_deferred_default_{}_{}", std::process::id(), unique);
    // Initialize the session factory first: it registers the `default`
    // schema in the DataFusion catalog used by the external-table fixture.
    let _factory = test_factory().await;
    // The proven external-table fixture also exercises the SQL DDL default
    // injection; one row keeps the explicit test build cheap.
    let client = setup_vector_table("pg_deferred_default", 50).await;
    let name = "pg_deferred_default".to_string();
    let info = client
        .get_table_info_by_table_name(&name, "default")
        .await
        .unwrap()
        .expect("created table metadata");
    let properties: serde_json::Value = serde_json::from_str(&info.properties).unwrap();
    assert!(properties.get("vector_index_columns").is_some());
    assert!(properties.get("index_maintenance").is_none());
    for removed in [
        "vector_index_maintenance",
        "vector_maintenance_mode",
        "vector_maintenance",
    ] {
        assert!(
            properties.get(removed).is_none(),
            "legacy property {removed} must not be persisted: {properties}"
        );
    }
    cleanup_vector_table(client.as_ref(), &name).await;
}

async fn setup_vector_table(table: &str, rows: i64) -> Arc<MetaDataClient> {
    let client = Arc::new(
        MetaDataClient::from_env()
            .await
            .expect("PostgreSQL required"),
    );
    let _ = client.drop_table(table, "default").await;
    let location = std::env::current_dir().unwrap().join("default").join(table);
    let _ = std::fs::remove_dir_all(&location);
    let ctx = lakesoul_datafusion::create_lakesoul_session_ctx(
        Arc::clone(&client),
        &lakesoul_datafusion::cli::CoreArgs::from_env(),
    )
    .expect("lakesoul session");
    let config = r#"[{"column":"vec","dim":8,"nlist":4,"total_bits":7,"metric":"L2"}]"#;
    let create_sql = format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table} (
            id BIGINT NOT NULL PRIMARY KEY,
            vec FLOAT[] NOT NULL
         ) STORED AS LAKESOUL LOCATION '{}'
         OPTIONS ('vector_index_columns' '{config}', 'hashBucketNum' '4')",
        location.display()
    );
    ctx.sql(&create_sql).await.unwrap().collect().await.unwrap();
    let insert_sql = format!(
        "INSERT INTO \"lakesoul\".default.{table}
         SELECT CAST(g.value AS BIGINT),
                ARRAY[sin(g.value), cos(g.value), g.value * 0.1, 0.5, -0.5, 1.0, -1.0, g.value * 0.01]
         FROM generate_series(0, {}) AS g(value)",
        rows - 1
    );
    ctx.sql(&insert_sql).await.unwrap().collect().await.unwrap();
    // Vector maintenance is deferred: build the index explicitly for tests
    // that assert the index-only plan instead of waiting for a worker.
    let table_info = client
        .get_table_info_by_table_name(table, "default")
        .await
        .unwrap()
        .expect("vector test table");
    lakesoul_datafusion::vector_index::rebuild_vector_index_for_table(
        client.as_ref(),
        &table_info,
        &["id".to_string()],
        lakesoul_common::misc::SecretMap::new(),
    )
    .await
    .expect("build vector index");
    client
}

/// Drop a test table and its data directory.
async fn cleanup_vector_table(client: &MetaDataClient, table: &str) {
    let _ = client.drop_table(table, "default").await;
    let _ = std::fs::remove_dir_all(
        std::env::current_dir().unwrap().join("default").join(table),
    );
}

type QueryResult = (Arc<Vec<FieldInfo>>, Vec<Vec<Option<String>>>);

/// Decode a text-format `DataRow`: one `i32` length per cell, `-1` for NULL.
fn decode_text_row(row: &DataRow) -> Vec<Option<String>> {
    let mut cells = Vec::new();
    let mut offset = 0usize;
    while offset + 4 <= row.data.len() {
        let length = i32::from_be_bytes(row.data[offset..offset + 4].try_into().unwrap());
        offset += 4;
        if length < 0 {
            cells.push(None);
            continue;
        }
        let length = length as usize;
        cells.push(Some(
            String::from_utf8_lossy(&row.data[offset..offset + length]).to_string(),
        ));
        offset += length;
    }
    cells
}

/// Run one statement through the router and collect the text rows of every
/// query response, with each response's row description.
async fn run_query(
    router: &LakeSoulQueryRouter,
    client: &mut MockClient,
    sql: &str,
) -> Vec<QueryResult> {
    let responses =
        <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(router, client, sql)
            .await
            .unwrap_or_else(|error| panic!("query failed: {error}\nsql: {sql}"));
    let mut results = Vec::new();
    for response in responses {
        if let Response::Query(mut query) = response {
            let mut rows = Vec::new();
            while let Some(row) = query.data_rows.next().await {
                rows.push(decode_text_row(&row.expect("row")));
            }
            results.push((query.row_schema, rows));
        }
    }
    results
}

/// The first column of every row, in order.
fn first_column(results: &[QueryResult]) -> Vec<Option<String>> {
    results
        .iter()
        .flat_map(|(_, rows)| rows.iter().map(|row| row[0].clone()))
        .collect()
}

/// The concatenated text of an `EXPLAIN` (every column: the plan type and
/// the plan itself).
fn explain_text(results: &[QueryResult]) -> String {
    results
        .iter()
        .flat_map(|(_, rows)| rows.iter())
        .flat_map(|row| row.iter().flatten().cloned())
        .collect::<Vec<_>>()
        .join("\n")
}

fn as_f64(cell: &Option<String>) -> f64 {
    cell.as_deref().expect("value").parse().expect("number")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgvector_distance_operators_use_the_vector_index() {
    let table = "pgvector_ops";
    let meta = setup_vector_table(table, 50).await;
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    let query = generated_vector(7);
    let literal = vector_text(&query);

    // `<->` is the Euclidean distance: the distance of the row it points at
    // is zero, and the indexed top-k matches the exact top-k.
    let sql = format!("SELECT vec <-> '{literal}' FROM {table} WHERE id = 7");
    let rows = run_query(&router, &mut client, &sql).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].1.len(), 1, "{rows:?}");
    assert!(as_f64(&rows[0].1[0][0]).abs() < 1e-5, "{rows:?}");

    // The generated corpus is symmetric around row 7, so the top-k assertion
    // uses a perturbed query with well-separated distances.
    let probe = perturbed_query();
    let probe_text = vector_text(&probe);
    // The service default is index-only now; this comparison is about the
    // exact vector distance, so opt into the exact re-rank explicitly.
    run_query(
        &router,
        &mut client,
        "SET lakesoul_vector_search.rerank = 'exact'",
    )
    .await;
    let sql = format!("SELECT id FROM {table} ORDER BY vec <-> '{probe_text}' LIMIT 3");
    let ids: Vec<i64> = first_column(&run_query(&router, &mut client, &sql).await)
        .iter()
        .map(|cell| as_f64(cell) as i64)
        .collect();
    assert_eq!(ids, exact_top_k(&probe, 3, 50));

    // `<#>` is the *negative* inner product; `<=>` is the cosine distance.
    let unit = [1.0f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let unit_text = vector_text(&unit);
    let stored = generated_vector(7);
    let rows = run_query(
        &router,
        &mut client,
        &format!("SELECT vec <#> '{unit_text}' FROM {table} WHERE id = 7"),
    )
    .await;
    let expected = -(stored[0] as f64);
    assert!(
        (as_f64(&rows[0].1[0][0]) - expected).abs() < 1e-5,
        "{rows:?}"
    );

    let rows = run_query(
        &router,
        &mut client,
        &format!("SELECT vec <=> '{unit_text}' FROM {table} WHERE id = 7"),
    )
    .await;
    let expected = 1.0 - stored[0] as f64 / vector_norm(&stored);
    assert!(
        (as_f64(&rows[0].1[0][0]) - expected).abs() < 1e-5,
        "{rows:?}"
    );

    // The rewrite keeps the vector-index pushdown ...
    let sql = format!("SELECT id FROM {table} ORDER BY vec <-> '{literal}' LIMIT 3");
    let explain = explain_text(
        &run_query(&router, &mut client, &format!("EXPLAIN VERBOSE {sql}")).await,
    );
    assert!(explain.contains("LakeSoulVectorSearchExec"), "{explain}");

    // ... and the session option switches it to index-only ordering.
    run_query(
        &router,
        &mut client,
        "SET lakesoul_vector_search.rerank = 'index'",
    )
    .await;
    let explain = explain_text(
        &run_query(&router, &mut client, &format!("EXPLAIN VERBOSE {sql}")).await,
    );
    assert!(explain.contains("order_by=true"), "{explain}");
    assert!(!explain.contains("SortExec"), "{explain}");

    cleanup_vector_table(&meta, table).await;
}

/// Run one prepared statement with one pgvector parameter (declared the way
/// a driver does: the vector OID in `Parse`, the text form in `Bind`) and
/// return the rows it produced.
async fn run_prepared_vector_query(
    router: &LakeSoulQueryRouter,
    client: &mut MockClient,
    sql: &str,
    parameter: &[f32],
) -> Vec<Vec<Option<String>>> {
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        router,
        client,
        Parse::new(
            None,
            sql.to_string(),
            vec![datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID],
        ),
    )
    .await
    .expect("on_parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        router,
        client,
        Bind::new(
            None,
            None,
            vec![0],
            vec![Some(bytes::Bytes::from(
                vector_text(parameter).into_bytes(),
            ))],
            vec![],
        ),
    )
    .await
    .expect("on_bind");
    let before = client
        .sent_messages()
        .iter()
        .filter(|message| matches!(message, PgWireBackendMessage::DataRow(_)))
        .count();
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        router,
        client,
        Execute::new(None, 0),
    )
    .await
    .expect("on_execute");
    client
        .sent_messages()
        .iter()
        .filter_map(|message| match message {
            PgWireBackendMessage::DataRow(row) => Some(decode_text_row(row)),
            _ => None,
        })
        .skip(before)
        .collect()
}

/// Run one prepared statement with one text parameter, the way a driver's
/// type introspection does (`SELECT ... WHERE oid = to_regtype($1)`), and
/// return the rows it produced.
async fn run_prepared_text_query(
    router: &LakeSoulQueryRouter,
    client: &mut MockClient,
    sql: &str,
    parameter: &str,
) -> Vec<Vec<Option<String>>> {
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        router,
        client,
        Parse::new(None, sql.to_string(), vec![25]), // 25 = text
    )
    .await
    .expect("on_parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        router,
        client,
        Bind::new(
            None,
            None,
            vec![0],
            vec![Some(bytes::Bytes::from(parameter.as_bytes().to_vec()))],
            vec![],
        ),
    )
    .await
    .expect("on_bind");
    let before = client
        .sent_messages()
        .iter()
        .filter(|message| matches!(message, PgWireBackendMessage::DataRow(_)))
        .count();
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        router,
        client,
        Execute::new(None, 0),
    )
    .await
    .expect("on_execute");
    client
        .sent_messages()
        .iter()
        .filter_map(|message| match message {
            PgWireBackendMessage::DataRow(row) => Some(decode_text_row(row)),
            _ => None,
        })
        .skip(before)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn to_regtype_resolves_pgvector_type_for_drivers() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    // The pgvector psycopg driver resolves the extension type before it can
    // register its numpy adapters (psycopg's `TypeInfo.fetch('vector')`).
    let rows = run_query(
        &router,
        &mut client,
        "SELECT to_regtype('vector'), to_regtype('bit'), to_regtype('no_such_type')",
    )
    .await;
    let vector_oid = datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID as f64;
    assert_eq!(rows[0].1.len(), 1, "{rows:?}");
    assert_eq!(as_f64(&rows[0].1[0][0]), vector_oid, "{rows:?}");
    assert_eq!(as_f64(&rows[0].1[0][1]), 1560.0, "{rows:?}");
    assert_eq!(rows[0].1[0][2], None, "{rows:?}");

    // The exact lookup shape psycopg builds around to_regtype().
    let rows = run_query(
        &router,
        &mut client,
        "SELECT typname, oid FROM pg_type WHERE oid = to_regtype('vector')",
    )
    .await;
    assert_eq!(rows[0].1.len(), 1, "{rows:?}");
    assert_eq!(rows[0].1[0][0].as_deref(), Some("vector"), "{rows:?}");
    assert_eq!(as_f64(&rows[0].1[0][1]), vector_oid, "{rows:?}");

    // ... and through the extended protocol, with the name bound as $1
    // exactly like the client sends it.
    let rows = run_prepared_text_query(
        &router,
        &mut client,
        "SELECT oid FROM pg_type WHERE oid = to_regtype($1)",
        "vector",
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(as_f64(&rows[0][0]), vector_oid, "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgvector_prepared_parameter_binds_a_vector() {
    let table = "pgvector_prepared";
    let meta = setup_vector_table(table, 20).await;
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    let query = generated_vector(9);
    let sql = format!("SELECT id FROM {table} ORDER BY vec <-> $1::vector(8) LIMIT 1");

    // The parameter is reported as the pgvector type, so a driver knows to
    // bind it with its vector adapter.
    let parser = <LakeSoulQueryRouter as ExtendedQueryHandler>::query_parser(&router);
    let statement = parser
        .parse_sql(&client, &sql, &[])
        .await
        .expect("parse")
        .expect("statement");
    let types = parser.get_parameter_types(&statement).expect("types");
    assert_eq!(types.len(), 1, "{types:?}");
    assert_eq!(
        types[0].oid(),
        datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID,
        "{types:?}"
    );

    let rows = run_prepared_vector_query(&router, &mut client, &sql, &query).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(as_f64(&rows[0][0]) as i64, 9);

    // The shape a driver sends when it relies on the server for the
    // dimension: a bare `$1`, whose type and dimension come from the column
    // on the other side of the operator.
    let uncast = format!("SELECT id FROM {table} ORDER BY vec <-> $1 LIMIT 1");
    let statement = parser
        .parse_sql(&client, &uncast, &[])
        .await
        .expect("parse")
        .expect("statement");
    let types = parser.get_parameter_types(&statement).expect("types");
    assert_eq!(
        types[0].oid(),
        datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID,
        "{types:?}"
    );
    let rows = run_prepared_vector_query(&router, &mut client, &uncast, &query).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(as_f64(&rows[0][0]) as i64, 9);

    cleanup_vector_table(&meta, table).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgvector_parameter_and_edge_cases() {
    let table = "pgvector_edges";
    let meta = setup_vector_table(table, 20).await;
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    // A `vector(n)` literal that disagrees with its own text is rejected
    // instead of comparing only the shared prefix.
    let outcome = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        &format!("SELECT vec <-> '[1,2]'::vector(8) FROM {table} WHERE id = 7"),
    )
    .await;
    let message = format!("{outcome:?}");
    assert!(
        message.contains("does not match the declared dimension"),
        "{message}"
    );

    // `NULL <-> vector` is NULL, not a type error.
    let rows = run_query(
        &router,
        &mut client,
        &format!("SELECT NULL <-> '[1,2,3,4,5,6,7,8]' FROM {table} WHERE id = 7"),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].1[0][0], None, "{rows:?}");

    // A malformed literal keeps the upstream error.
    let outcome = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        &format!("SELECT vec <-> 'oops' FROM {table} WHERE id = 7"),
    )
    .await;
    assert!(outcome.is_err(), "{outcome:?}");

    cleanup_vector_table(&meta, table).await;
}

/// The stored vector columns are reported as the pgvector `vector` type, so a
/// driver registered for it decodes results as vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgvector_results_report_the_vector_type() {
    let table = "pgvector_types";
    let meta = setup_vector_table(table, 5).await;
    let factory = test_factory().await;
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    let pg_vector_oid = datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID;
    let results = run_query(
        &router,
        &mut client,
        &format!("SELECT id, vec FROM {table} WHERE id = 3"),
    )
    .await;
    let (schema, rows) = &results[0];
    assert_eq!(schema.len(), 2, "{schema:?}");
    assert_eq!(
        schema[0].datatype().oid(),
        datafusion_postgres::pgwire::api::Type::INT8.oid(),
        "other columns keep their type: {schema:?}"
    );
    assert_eq!(
        schema[1].datatype().oid(),
        pg_vector_oid,
        "the vector column is reported as the pgvector type: {schema:?}"
    );
    // The value is encoded in the pgvector text form; a registered driver
    // parses it back into the stored vector.
    let text = rows[0][1].as_deref().expect("vector value");
    let values: Vec<f32> = text
        .trim_start_matches('[')
        .trim_end_matches(']')
        .split(',')
        .map(|value| value.parse().expect("number"))
        .collect();
    assert_eq!(values, generated_vector(3).to_vec(), "{text}");

    // `SELECT *` keeps the same report.
    let results = run_query(
        &router,
        &mut client,
        &format!("SELECT * FROM {table} WHERE id = 3"),
    )
    .await;
    let (schema, _) = &results[0];
    let vec_index = schema
        .iter()
        .position(|field| field.name() == "vec")
        .expect("the vec column is in the result");
    assert_eq!(
        schema[vec_index].datatype().oid(),
        pg_vector_oid,
        "{schema:?}"
    );

    // The index-backed search still works with the marker in place.
    let probe = vector_text(&generated_vector(1));
    let results = run_query(
        &router,
        &mut client,
        &format!("SELECT id FROM {table} ORDER BY vec <-> '{probe}' LIMIT 1"),
    )
    .await;
    assert_eq!(as_f64(&first_column(&results)[0]) as i64, 1);

    cleanup_vector_table(&meta, table).await;
}

/// The connection's configured vector-search probes.
fn vector_search_nprobe(context: &SessionContext) -> Option<usize> {
    context
        .state()
        .config()
        .options()
        .extensions
        .get::<lakesoul_datafusion::udf::vector_search_marker::LakeSoulVectorSearchConfig>()
        .map(|options| options.nprobe)
}

/// pgvector's `ivfflat.probes` GUC is served from the connection's
/// vector-search `nprobe`: `SET` writes it, `SHOW` reads it back, and the SQL
/// option the scan uses is the same one.
#[tokio::test]
async fn pgvector_probes_guc_maps_to_nprobe() {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session(&factory, &mut client, "user_a").await;
    let router = LakeSoulQueryRouter::new();

    // The session default.
    let results = run_query(&router, &mut client, "SHOW ivfflat.probes").await;
    assert_eq!(first_column(&results), vec![Some("64".to_string())]);

    // `SET` applies to this connection's vector-search options ...
    run_query(&router, &mut client, "SET ivfflat.probes = 7").await;
    assert_eq!(vector_search_nprobe(&state.session.context), Some(7));
    let results = run_query(&router, &mut client, "SHOW ivfflat.probes").await;
    assert_eq!(
        results[0].0[0].name(),
        "ivfflat.probes",
        "SHOW reports the GUC name: {results:?}"
    );
    assert_eq!(first_column(&results), vec![Some("7".to_string())]);

    // ... which is the option the LakeSoul SQL surface sets too.
    run_query(
        &router,
        &mut client,
        "SET lakesoul_vector_search.nprobe = 9",
    )
    .await;
    assert_eq!(vector_search_nprobe(&state.session.context), Some(9));

    // Out-of-range values are rejected the way pgvector does.
    let outcome = <LakeSoulQueryRouter as SimpleQueryHandler>::do_query(
        &router,
        &mut client,
        "SET ivfflat.probes = 0",
    )
    .await;
    let message = format!("{outcome:?}");
    assert!(outcome.is_err(), "{message}");
    assert!(message.contains("expects 1..32768"), "{message}");
    assert_eq!(vector_search_nprobe(&state.session.context), Some(9));

    // The extended protocol — what drivers use — goes through the same hook.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "SET ivfflat.probes = 5".to_string(), vec![]),
    )
    .await
    .expect("on_parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(None, None, vec![], vec![], vec![]),
    )
    .await
    .expect("on_bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(None, 0),
    )
    .await
    .expect("on_execute");
    assert_eq!(vector_search_nprobe(&state.session.context), Some(5));
}

// ---------------------------------------------------------------------------
// Transaction blocks
// ---------------------------------------------------------------------------

/// Runs one statement through the transaction hook directly, so a test observes
/// the `Response` pgwire would turn into messages and the SQLSTATE of a
/// refusal. `None` means the hook does not answer that statement.
async fn transaction_response(
    state: &Arc<ConnectionSession>,
    client: &mut dyn datafusion_postgres::hooks::HookClient,
    sql: &str,
) -> Option<PgWireResult<Response>> {
    // The server's own parser: unlike `sqlparser`'s, it accepts PostgreSQL
    // spellings such as `ABORT` and rewrites them to the statements the hook
    // answers.
    let statement = datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser::new()
        .parse(sql)
        .expect("the test SQL parses")
        .into_iter()
        .next()
        .expect("one statement");
    crate::transaction::LakeSoulTransactionHook
        .handle_simple_query(&statement, &state.session.context, client)
        .await
}

/// SQLSTATE of a hook refusal.
fn user_error_code(error: &PgWireError) -> &str {
    match error {
        PgWireError::UserError(info) => &info.code,
        other => panic!("expected a user error, got {other:?}"),
    }
}

/// The command tag of a transaction-end response.
fn transaction_tag(response: Response) -> String {
    let Response::TransactionEnd(tag) = response else {
        panic!("expected a transaction end, got {response:?}");
    };
    pgwire::messages::response::CommandComplete::from(tag).tag
}

/// `BEGIN` opens the block, the block runs statements, `COMMIT` closes it.
#[tokio::test]
async fn begin_opens_and_commit_closes_a_transaction_block() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("begin".to_string()),
    )
    .await
    .expect("begin");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Transaction,
        "BEGIN enters the block"
    );
    assert!(
        state.transaction.lock().is_some(),
        "BEGIN records the block"
    );

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("select 1".to_string()),
    )
    .await
    .expect("a read runs inside the block");

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("commit".to_string()),
    )
    .await
    .expect("commit");
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Idle,
        "COMMIT leaves the block"
    );
    assert!(state.transaction.lock().is_none(), "COMMIT ends the block");
}

/// A second `BEGIN` is a warning, not a second block: PostgreSQL keeps the one
/// transaction and reports it with the plain command tag.
#[tokio::test]
async fn a_nested_begin_does_not_open_a_second_block() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    let first = transaction_response(&state, &mut client, "begin")
        .await
        .expect("BEGIN is answered")
        .expect("BEGIN succeeds");
    assert!(
        matches!(first, Response::TransactionStart(_)),
        "the first BEGIN starts the transaction"
    );
    // pgwire reports the transaction once the response is sent.
    client.set_transaction_status(TransactionStatus::Transaction);
    let second = transaction_response(&state, &mut client, "begin")
        .await
        .expect("a nested BEGIN is still answered")
        .expect("a nested BEGIN is not an error");
    assert!(
        matches!(second, Response::Execution(_)),
        "a nested BEGIN reports the plain tag"
    );
    assert!(
        state.transaction.lock().is_some(),
        "the original block is still open"
    );
}

/// Savepoints stage and truncate; only the `AND CHAIN` forms stay refused.
#[tokio::test]
async fn savepoints_work_and_chained_commits_are_refused() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("begin");

    for sql in ["savepoint s", "savepoint s", "rollback to savepoint s"] {
        let response = transaction_response(&state, &mut client, sql)
            .await
            .unwrap_or_else(|| panic!("{sql} is answered"))
            .unwrap_or_else(|error| panic!("{sql} failed: {error:?}"));
        assert!(matches!(response, Response::Execution(_)), "{sql}");
    }
    let missing = transaction_response(&state, &mut client, "release savepoint missing")
        .await
        .expect("answered")
        .expect_err("an unknown savepoint is refused");
    assert!(matches!(user_error_code(&missing), "3B001"));

    for sql in ["commit and chain", "rollback and chain"] {
        let error = transaction_response(&state, &mut client, sql)
            .await
            .unwrap_or_else(|| panic!("{sql} is answered"))
            .expect_err(sql);
        assert_eq!(user_error_code(&error), "0A000", "{sql}");
    }
}

/// `DISCARD ALL` cannot run inside a transaction block; outside one it still
/// reaches the settings hook.
#[tokio::test]
async fn discard_all_is_refused_inside_a_block_only() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("begin");
    // pgwire reports the transaction once the response is sent.
    client.set_transaction_status(TransactionStatus::Transaction);
    let error = transaction_response(&state, &mut client, "discard all")
        .await
        .expect("DISCARD ALL is answered inside a block")
        .expect_err("DISCARD ALL cannot run inside a block");
    assert_eq!(user_error_code(&error), "25001");
    let commit = transaction_response(&state, &mut client, "commit")
        .await
        .expect("answered")
        .expect("commit succeeds");
    assert_eq!(transaction_tag(commit), "COMMIT");

    assert!(
        transaction_response(&state, &mut client, "discard all")
            .await
            .is_none(),
        "outside a block the settings hook claims DISCARD ALL"
    );
    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("discard all".to_string()),
    )
    .await
    .expect("DISCARD ALL still runs outside a block");
}

/// `DEALLOCATE`, `DEALLOCATE ALL` and `DISCARD ALL` drop named statements from
/// pgwire's store and the connection's per-statement maps while keeping the
/// unnamed statement intact.
#[tokio::test]
async fn deallocate_and_discard_clear_named_statements_and_tracking() {
    let factory = test_factory().await;
    let router = LakeSoulQueryRouter::new();
    let mut client = MockClient::new();
    attach_session(&factory, &mut client, "user_a").await;
    let state = super::connection_session(&client).expect("session");
    let some = |name: &str| Some(name.to_string());

    for (name, sql) in [
        (None, "select 1"),
        (some("first"), "select 1"),
        (some("second"), "select 2"),
        (some("empty"), ""),
        (some("Mixed"), "select 3"),
    ] {
        router
            .on_parse(&mut client, Parse::new(name, sql.to_string(), vec![]))
            .await
            .expect("parse");
    }
    for name in [
        pgwire::api::DEFAULT_NAME,
        "first",
        "second",
        "empty",
        "Mixed",
    ] {
        assert!(
            client.portal_store().get_statement(name).is_some(),
            "before {name}"
        );
        assert!(state.settings.tracks(name), "before {name}");
        assert!(state.cancellation.has_statement(name), "before {name}");
    }

    router
        .on_query(&mut client, Query::new("DEALLOCATE FIRST".to_string()))
        .await
        .expect("DEALLOCATE FIRST");
    assert!(client.portal_store().get_statement("first").is_none());
    assert!(!state.settings.tracks("first"));
    assert!(!state.cancellation.has_statement("first"));
    assert!(client.portal_store().get_statement("second").is_some());

    let missing = router
        .on_query(&mut client, Query::new("DEALLOCATE Mixed".to_string()))
        .await
        .expect_err("unquoted Mixed folds to lower case");
    assert_eq!(user_error_code(&missing), "26000");

    let empty_parse = router
        .on_parse(
            &mut client,
            Parse::new(some("empty_ident"), "DEALLOCATE \"\"".to_string(), vec![]),
        )
        .await
        .expect_err("empty quoted identifier must fail at Parse");
    assert_eq!(user_error_code(&empty_parse), "42601");

    let empty_query = router
        .on_query(&mut client, Query::new("DEALLOCATE \"\"".to_string()))
        .await
        .expect_err("empty quoted identifier must fail in simple query");
    assert_eq!(user_error_code(&empty_query), "42601");

    let unnamed = router
        .on_query(
            &mut client,
            Query::new(format!("DEALLOCATE \"{}\"", pgwire::api::DEFAULT_NAME)),
        )
        .await
        .expect_err("internal default name must not address unnamed statement");
    assert_eq!(user_error_code(&unnamed), "26000");
    assert!(
        client
            .portal_store()
            .get_statement(pgwire::api::DEFAULT_NAME)
            .is_some()
    );
    assert!(state.settings.tracks(pgwire::api::DEFAULT_NAME));
    assert!(state.cancellation.has_statement(pgwire::api::DEFAULT_NAME));

    router
        .on_query(&mut client, Query::new("DEALLOCATE \"Mixed\"".to_string()))
        .await
        .expect("quoted Mixed matches exact case");
    assert!(client.portal_store().get_statement("Mixed").is_none());

    router
        .on_query(&mut client, Query::new("DEALLOCATE ALL".to_string()))
        .await
        .expect("DEALLOCATE ALL");
    for name in ["first", "second", "empty", "Mixed"] {
        assert!(
            client.portal_store().get_statement(name).is_none(),
            "{name}"
        );
        assert!(!state.settings.tracks(name), "{name}");
        assert!(!state.cancellation.has_statement(name), "{name}");
    }
    assert!(
        client
            .portal_store()
            .get_statement(pgwire::api::DEFAULT_NAME)
            .is_some()
    );
    assert!(state.settings.tracks(pgwire::api::DEFAULT_NAME));
    assert!(state.cancellation.has_statement(pgwire::api::DEFAULT_NAME));

    router
        .on_parse(
            &mut client,
            Parse::new(some("after_discard"), "select 4".to_string(), vec![]),
        )
        .await
        .expect("parse before discard");
    router
        .on_query(&mut client, Query::new("DISCARD ALL".to_string()))
        .await
        .expect("DISCARD ALL");
    assert!(
        client
            .portal_store()
            .get_statement("after_discard")
            .is_none()
    );
    assert!(!state.settings.tracks("after_discard"));
    assert!(!state.cancellation.has_statement("after_discard"));
    assert!(
        client
            .portal_store()
            .get_statement(pgwire::api::DEFAULT_NAME)
            .is_some()
    );
}

/// `COMMIT` in a failed block publishes nothing: it is answered with the
/// `ROLLBACK` tag and ends the transaction.
#[tokio::test]
async fn commit_in_a_failed_block_is_answered_with_rollback() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("begin");
    // What pgwire leaves behind after a statement of the block failed.
    client.set_transaction_status(TransactionStatus::Error);

    let response = transaction_response(&state, &mut client, "commit")
        .await
        .expect("answered")
        .expect("COMMIT in a failed block is not an error");
    assert_eq!(transaction_tag(response), "ROLLBACK");
    assert!(
        state.transaction.lock().is_none(),
        "the failed block is over"
    );
}

/// A portal bound inside the block does not survive it: PostgreSQL destroys
/// every portal at the end of a transaction.
#[tokio::test]
async fn a_named_portal_does_not_survive_commit() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("begin".to_string()),
    )
    .await
    .expect("begin");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(Some("stmt".to_string()), "select 1".to_string(), vec![]),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("stmt".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect("execute");
    assert_eq!(
        state.cancellation.portal_count(),
        1,
        "the portal is live inside the block"
    );

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("commit".to_string()),
    )
    .await
    .expect("commit");
    assert_eq!(
        state.cancellation.portal_count(),
        0,
        "the block's portals are destroyed with it"
    );
    let error = <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect_err("a portal destroyed by COMMIT cannot execute");
    assert!(
        format!("{error}").contains("not found"),
        "the error names the missing portal: {error}"
    );
}

/// A block whose `BEGIN` response was interrupted never reached the client:
/// pgwire reports the transaction only after the response is sent, so the
/// client is still Idle. Such a block is not treated as nested - the next
/// `BEGIN` opens the transaction the client asked for - and it does not make
/// `DISCARD ALL` refuse.
#[tokio::test]
async fn a_block_the_client_never_saw_is_replaced_by_the_next_begin() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    // The hook installs the block; the status transition happens after the
    // response is sent, and this test simulates a send that never completed.
    let first = transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("begin");
    assert!(matches!(first, Response::TransactionStart(_)));
    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Idle,
        "the client never saw the transaction"
    );

    let second = transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("a second BEGIN opens the block the client asks for");
    assert!(
        matches!(second, Response::TransactionStart(_)),
        "an unannounced block is replaced, not reported as nested"
    );
    assert!(
        transaction_response(&state, &mut client, "discard all")
            .await
            .is_none(),
        "no transaction the client knows about, so DISCARD ALL is allowed"
    );

    // The statement boundary undoes an unannounced block and its sink, so the
    // next autocommit write publishes instead of staging into it.
    crate::transaction::reconcile(&state, TransactionStatus::Idle).await;
    assert!(
        state.transaction.lock().is_none(),
        "reconcile ends the block"
    );
    assert!(
        lakesoul_datafusion::write_mode::LakeSoulDeferredCommit::from_context(
            &state.session.context
        )
        .is_none(),
        "reconcile clears the sink"
    );
}

/// `END` is `COMMIT` and `ABORT` is `ROLLBACK`, as PostgreSQL parses them.
#[tokio::test]
async fn end_and_abort_use_the_commit_and_rollback_paths() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    for (opens, closes, expected) in [
        ("begin", "end", "COMMIT"),
        ("begin", "abort", "ROLLBACK"),
        ("begin", "commit and no chain", "COMMIT"),
        ("begin", "rollback and no chain", "ROLLBACK"),
    ] {
        transaction_response(&state, &mut client, opens)
            .await
            .expect("answered")
            .expect(opens);
        let response = transaction_response(&state, &mut client, closes)
            .await
            .expect("answered")
            .expect(closes);
        assert_eq!(transaction_tag(response), expected, "{closes}");
        assert!(
            state.transaction.lock().is_none(),
            "{closes} ends the block"
        );
    }
}

/// `COMMIT` and `ROLLBACK` outside a block still answer, and leave the
/// connection idle - as PostgreSQL does.
#[tokio::test]
async fn endings_outside_a_block_answer_without_a_block() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    for (sql, expected) in [("commit", "COMMIT"), ("rollback", "ROLLBACK")] {
        let response = transaction_response(&state, &mut client, sql)
            .await
            .expect("answered")
            .expect(sql);
        assert_eq!(transaction_tag(response), expected, "{sql}");
        assert!(state.transaction.lock().is_none(), "{sql} opens nothing");
    }
}

/// A `COMMIT` sent through a portal publishes at `Execute`, and destroys the
/// block's portals with it.
#[tokio::test]
async fn an_extended_protocol_commit_closes_the_block() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);
    let router = LakeSoulQueryRouter::new();

    <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
        &router,
        &mut client,
        Query::new("begin".to_string()),
    )
    .await
    .expect("begin");
    // A portal that belongs to the block.
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(Some("stmt".to_string()), "select 1".to_string(), vec![]),
    )
    .await
    .expect("parse");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(
            Some("p".to_string()),
            Some("stmt".to_string()),
            vec![],
            vec![],
            vec![],
        ),
    )
    .await
    .expect("bind");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(Some("p".to_string()), 0),
    )
    .await
    .expect("execute");

    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_parse(
        &router,
        &mut client,
        Parse::new(None, "commit".to_string(), vec![]),
    )
    .await
    .expect("parse commit");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_bind(
        &router,
        &mut client,
        Bind::new(None, None, vec![], vec![], vec![]),
    )
    .await
    .expect("bind commit");
    <LakeSoulQueryRouter as ExtendedQueryHandler>::on_execute(
        &router,
        &mut client,
        Execute::new(None, 0),
    )
    .await
    .expect("execute commit");

    assert_eq!(
        client.transaction_status(),
        TransactionStatus::Idle,
        "the extended COMMIT ends the transaction"
    );
    assert!(state.transaction.lock().is_none(), "the block is gone");
    assert_eq!(
        state.cancellation.portal_count(),
        0,
        "the block's portals are destroyed with it"
    );
}

/// `BEGIN` installs the sink the write path stages into; `COMMIT`/`ROLLBACK`
/// clear it again, so an autocommit write publishes immediately.
#[tokio::test]
async fn a_block_installs_and_clears_the_deferred_commit_sink() {
    let factory = test_factory().await;
    let mut mock = MockClient::new();
    let state = attach_session(&factory, &mut mock, "user_a").await;
    let mut client = TrackingClient::new(mock);

    assert!(
        state
            .session
            .context
            .state()
            .config()
            .get_extension::<lakesoul_datafusion::write_mode::LakeSoulDeferredCommit>()
            .is_some(),
        "the session config carries the deferred-commit handle"
    );
    assert!(
        lakesoul_datafusion::write_mode::LakeSoulDeferredCommit::from_context(
            &state.session.context
        )
        .is_none(),
        "no block, no sink"
    );

    transaction_response(&state, &mut client, "begin")
        .await
        .expect("answered")
        .expect("begin");
    assert!(
        lakesoul_datafusion::write_mode::LakeSoulDeferredCommit::from_context(
            &state.session.context
        )
        .is_some(),
        "BEGIN installs the sink"
    );

    client.set_transaction_status(TransactionStatus::Transaction);
    transaction_response(&state, &mut client, "rollback")
        .await
        .expect("answered")
        .expect("rollback");
    assert!(
        lakesoul_datafusion::write_mode::LakeSoulDeferredCommit::from_context(
            &state.session.context
        )
        .is_none(),
        "ROLLBACK clears the sink"
    );
}

/// The block's `COMMIT` maps metadata failures to the SQLSTATEs a client
/// retries on, a lost metadata `COMMIT` answer to `40003`, and every other
/// (pre-publication) failure to `XX000`.
#[test]
fn commit_failures_map_to_postgres_sqlstates() {
    let code = |error: lakesoul_metadata::LakeSoulMetaDataError| {
        match crate::transaction::commit_error(error) {
            pgwire::error::PgWireError::UserError(info) => info.code,
            other => panic!("COMMIT failures must be user errors, got {other:?}"),
        }
    };
    assert_eq!(
        code(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(
            "table redefined".to_string()
        )),
        "40001"
    );
    assert_eq!(
        code(lakesoul_metadata::LakeSoulMetaDataError::InsertConflict {
            table_id: "t".to_string(),
            partition_desc: "p".to_string(),
            expected_version: 0,
            actual_version: 1,
        }),
        "40001"
    );
    assert_eq!(
        code(lakesoul_metadata::LakeSoulMetaDataError::NotFound(
            "table gone".to_string()
        )),
        "40001"
    );
    assert_eq!(
        code(lakesoul_metadata::LakeSoulMetaDataError::Internal(
            "bug".to_string()
        )),
        "XX000"
    );
    // Any client error without a SQLSTATE stands in for a dropped connection.
    let connection_error = || {
        "port=not-a-port"
            .parse::<tokio_postgres::Config>()
            .expect_err("an invalid port is a client-side error")
    };
    // The metadata layer reports an unknown outcome only for the `COMMIT`
    // round trip itself: the block may be published, and a replay would
    // publish it twice.
    assert_eq!(
        code(
            lakesoul_metadata::LakeSoulMetaDataError::InsertCommitOutcomeUnknown(
                connection_error()
            )
        ),
        "40003"
    );
    // The message speaks for the `COMMIT`, not for the INSERT wording of the
    // metadata error it wraps.
    match crate::transaction::commit_error(
        lakesoul_metadata::LakeSoulMetaDataError::InsertCommitOutcomeUnknown(
            connection_error(),
        ),
    ) {
        pgwire::error::PgWireError::UserError(info) => assert!(
            info.message.starts_with("COMMIT outcome is unknown")
                && !info.message.contains("INSERT"),
            "{}",
            info.message
        ),
        other => panic!("COMMIT failures must be user errors, got {other:?}"),
    }
    // The same connection error before `COMMIT` was sent rolled the
    // metadata transaction back: nothing was published.
    assert_eq!(
        code(lakesoul_metadata::LakeSoulMetaDataError::PostgresError(
            connection_error()
        )),
        "XX000"
    );
}

/// A published block disarms its file owner: `COMMIT` returns control to a
/// cancellable statement, and a cancellation there must not delete files the
/// metadata transaction already references.
#[tokio::test]
async fn dropping_a_published_block_deletes_nothing() {
    let dir = std::env::temp_dir().join(format!(
        "lakesoul-published-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temporary directory");
    let path = dir.join("part-0.parquet");
    std::fs::write(&path, b"published bytes").expect("write the staged file");
    let url = format!("file://{}", path.display());
    let context = datafusion::prelude::SessionContext::new();

    // Control: an owner that was never told the files are published deletes
    // them, so the assertion below cannot pass vacuously.
    drop(crate::transaction::StagedFiles::new(
        &context,
        vec![staged_file(&url)],
    ));
    let mut gone = false;
    for _ in 0..100 {
        if !path.exists() {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        gone,
        "unpublished staged files are deleted: {} still exists",
        path.display()
    );

    // Published: the owner is disarmed before any cancellable work.
    std::fs::write(&path, b"published bytes").expect("write the staged file");
    let writes = crate::transaction::StagedFiles::new(&context, vec![staged_file(&url)])
        .into_parts()
        .1;
    assert_eq!(writes.len(), 1, "the writes are returned for maintenance");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        path.exists(),
        "a published block must never delete its files: {}",
        path.display()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// One staged write holding a single added file.
fn staged_file(path: &str) -> lakesoul_datafusion::write_mode::StagedWrite {
    use lakesoul_metadata_proto::entity::{
        CommitOp, DataCommitInfo, DataFileOp, FileOp, TableInfo,
    };
    lakesoul_datafusion::write_mode::StagedWrite {
        table_info: std::sync::Arc::new(TableInfo {
            table_id: "published-file-test".to_string(),
            ..Default::default()
        }),
        data_commits: vec![DataCommitInfo {
            table_id: "published-file-test".to_string(),
            partition_desc: "p".to_string(),
            file_ops: vec![DataFileOp {
                path: path.to_string(),
                file_op: FileOp::Add as i32,
                ..Default::default()
            }],
            commit_op: CommitOp::AppendCommit as i32,
            ..Default::default()
        }],
        expected: None,
        rows: Vec::new(),
    }
}

/// A table whose files disagree on a column type no reader can reconcile is
/// `42804` (datatype_mismatch), however DataFusion wrapped the merge failure.
#[test]
fn incompatible_file_types_map_to_datatype_mismatch() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::error::ArrowError;
    use datafusion::error::DataFusionError;
    use lakesoul_io::file_format::IncompatibleColumnType;
    use rootcause::compat::boxed_error::IntoBoxedError;

    let incompatible = || IncompatibleColumnType {
        column: "qty".to_string(),
        from: DataType::Int32,
        to: DataType::Utf8View,
    };
    let wrapped = [
        DataFusionError::ArrowError(
            Box::new(ArrowError::ExternalError(Box::new(incompatible()))),
            None,
        ),
        DataFusionError::Context(
            "planning the scan".to_string(),
            Box::new(DataFusionError::ArrowError(
                Box::new(ArrowError::ExternalError(Box::new(incompatible()))),
                None,
            )),
        ),
        DataFusionError::External(Box::new(incompatible())),
        DataFusionError::Shared(Arc::new(DataFusionError::ArrowError(
            Box::new(ArrowError::ExternalError(
                rootcause::report!(incompatible())
                    .context("merging file schemas")
                    .into_boxed_error(),
            )),
            None,
        ))),
    ];
    for error in wrapped {
        let display = error.to_string();
        match super::map_statement_error(PgWireError::ApiError(Box::new(error))) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "42804", "{display}");
                assert!(info.message.contains("\"qty\""), "{}", info.message);
            }
            other => panic!("{display}: expected 42804, got {other:?}"),
        }
    }
    // Any other Arrow schema error keeps the generic mapping.
    let other = DataFusionError::ArrowError(
        Box::new(ArrowError::SchemaError("something else".to_string())),
        None,
    );
    assert!(matches!(
        super::map_statement_error(PgWireError::ApiError(Box::new(other))),
        PgWireError::ApiError(_)
    ));
}

/// A name the SQL planner could not resolve is PostgreSQL's `42703` or
/// `42702`, however DataFusion wrapped it; the same schema error raised by an
/// analyzer or optimizer rule is a broken plan and keeps the generic mapping.
#[test]
fn unresolved_columns_map_to_postgres_sqlstates() {
    use datafusion::common::{
        Column, DFSchema, Diagnostic, SchemaError, field_not_found,
        unqualified_field_not_found,
    };
    use datafusion::error::DataFusionError;
    use pgwire::error::PgWireError;

    let map = |error: DataFusionError| {
        super::map_statement_error(PgWireError::ApiError(Box::new(error)))
    };
    let unknown = || unqualified_field_not_found("nosuch", &DFSchema::empty());
    let ambiguous = || {
        DataFusionError::SchemaError(
            Box::new(SchemaError::AmbiguousReference {
                field: Box::new(Column::new_unqualified("id")),
            }),
            Box::new(None),
        )
    };
    let cases = [
        (unknown(), "42703", "column \"nosuch\" does not exist"),
        (
            field_not_found(Some("i"), "nosuch", &DFSchema::empty()),
            "42703",
            "column i.nosuch does not exist",
        ),
        (
            unknown().with_diagnostic(Diagnostic::new_error(
                "column 'nosuch' not found",
                None,
            )),
            "42703",
            "column \"nosuch\" does not exist",
        ),
        (
            DataFusionError::Shared(std::sync::Arc::new(unknown())),
            "42703",
            "column \"nosuch\" does not exist",
        ),
        (ambiguous(), "42702", "column reference \"id\" is ambiguous"),
    ];
    for (error, code, message) in cases {
        let display = error.to_string();
        match map(error) {
            PgWireError::UserError(info) => {
                assert_eq!(
                    (info.code.as_str(), info.message.as_str()),
                    (code, message),
                    "{display}"
                );
            }
            other => panic!("{display}: expected {code}, got {other:?}"),
        }
    }

    // Several unresolved names in one statement come as one collection: the
    // first one is reported, as PostgreSQL reports the first it meets.
    let other = || unqualified_field_not_found("other", &DFSchema::empty());
    for (error, code, message) in [
        (
            DataFusionError::Collection(vec![unknown(), other()]),
            "42703",
            "column \"nosuch\" does not exist",
        ),
        (
            DataFusionError::Collection(vec![ambiguous(), unknown()]),
            "42702",
            "column reference \"id\" is ambiguous",
        ),
    ] {
        let display = error.to_string();
        match map(error) {
            PgWireError::UserError(info) => {
                assert_eq!(
                    (info.code.as_str(), info.message.as_str()),
                    (code, message),
                    "{display}"
                );
            }
            other => panic!("{display}: expected {code}, got {other:?}"),
        }
    }

    let internal = [
        DataFusionError::Collection(vec![
            unknown(),
            DataFusionError::Plan("something else".to_string()),
        ]),
        DataFusionError::Collection(vec![
            unknown(),
            other().context("Optimizer rule 'push_down_filter' failed"),
        ]),
        unknown().context("Optimizer rule 'push_down_filter' failed"),
        ambiguous().context("type_coercion"),
        DataFusionError::SchemaError(
            Box::new(SchemaError::DuplicateUnqualifiedField {
                name: "id".to_string(),
            }),
            Box::new(None),
        ),
    ];
    for error in internal {
        let display = error.to_string();
        assert!(
            matches!(map(error), PgWireError::ApiError(_)),
            "{display} must keep the generic mapping"
        );
    }
}

#[test]
fn report_wrapped_cardinality_does_not_guess_between_multiple_causes() {
    use datafusion::error::DataFusionError;
    use datafusion::physical_plan::scalar_subquery::ScalarSubqueryCardinalityError;
    use pgwire::error::PgWireError;
    use rootcause::compat::{ReportAsError, boxed_error::IntoBoxedError};
    use rootcause::report;
    use rootcause::report_collection::ReportCollection;

    let map = |error| {
        super::map_statement_error(PgWireError::ApiError(Box::new(
            DataFusionError::External(error),
        )))
    };
    let nested = Box::new(ReportAsError::from(rootcause::Report::new(
        DataFusionError::External(Box::new(ScalarSubqueryCardinalityError)),
    )));
    let known = report!(ScalarSubqueryCardinalityError).context("evaluating subquery");
    for error in [known.into_boxed_error(), nested] {
        match map(error) {
            PgWireError::UserError(info) => assert_eq!(info.code, "21000"),
            other => panic!("expected a cardinality violation, got {other:?}"),
        }
    }

    let failures: ReportCollection = [
        report!(ScalarSubqueryCardinalityError)
            .into_dynamic()
            .into_cloneable(),
        report!(std::io::Error::other("table 'x' not found"))
            .into_dynamic()
            .into_cloneable(),
    ]
    .into_iter()
    .collect();
    let unknown = failures.context("parallel tasks failed").into_boxed_error();
    assert!(matches!(map(unknown), PgWireError::ApiError(_)));
    let missing = Box::new(DataFusionError::Plan("table 'x' not found".to_string()));
    match map(missing) {
        PgWireError::UserError(info) => assert_eq!(info.code, "42P01"),
        other => panic!("expected a missing relation, got {other:?}"),
    }
}

#[test]
fn report_wrapped_write_errors_keep_conflict_and_unknown_outcome_distinct() {
    use datafusion::error::DataFusionError;
    use lakesoul_datafusion::write_mode::WriteConflict;
    use lakesoul_metadata::LakeSoulMetaDataError;
    use pgwire::error::PgWireError;
    use rootcause::compat::{ReportAsError, boxed_error::IntoBoxedError};
    use rootcause::report;

    let conflict: Box<dyn std::error::Error + Send + Sync> =
        Box::new(ReportAsError::from(
            report!(WriteConflict {
                detail: "partition advanced".to_string()
            })
            .attach("validating the snapshot"),
        ));
    let connection_error = "port=not-a-port"
        .parse::<tokio_postgres::Config>()
        .expect_err("an invalid port is a client-side error");
    let unknown = report!(LakeSoulMetaDataError::InsertCommitOutcomeUnknown(
        connection_error
    ))
    .context("publishing file references")
    .into_boxed_error();
    for (error, expected) in [(conflict, "40001"), (unknown, "40003")] {
        match crate::insert::write_error(DataFusionError::External(error)) {
            PgWireError::UserError(info) => assert_eq!(info.code, expected),
            other => panic!("expected SQLSTATE {expected}, got {other:?}"),
        }
    }
}

#[test]
fn insert_recovers_remote_sqlstate_but_not_from_a_report_collection() {
    use datafusion::error::DataFusionError;
    use lakesoul_datafusion::write_mode::{EncodedViolation, WriteViolation};
    use pgwire::error::PgWireError;
    use rootcause::compat::boxed_error::IntoBoxedError;
    use rootcause::report;
    use rootcause::report_collection::ReportCollection;

    let encoded = EncodedViolation::new(WriteViolation::NotNull {
        column: "qty".to_string(),
    });
    let flattened = DataFusionError::Execution(encoded.to_string());
    match crate::insert::write_error(flattened) {
        PgWireError::UserError(info) => assert_eq!(info.code, "23502"),
        other => panic!("expected worker SQLSTATE 23502, got {other:?}"),
    }
    let failures: ReportCollection = [
        report!(encoded).into_dynamic().into_cloneable(),
        report!(std::io::Error::other("write failed"))
            .into_dynamic()
            .into_cloneable(),
    ]
    .into_iter()
    .collect();
    let error = DataFusionError::External(
        failures
            .context("parallel writes failed")
            .into_boxed_error(),
    );
    assert!(matches!(
        crate::insert::write_error(error),
        PgWireError::ApiError(_)
    ));
}

/// A replan may only proceed when the client-visible result columns are
/// unchanged: same names, same PostgreSQL types. Arrow-only differences
/// (`Utf8` vs `Utf8View`, nullability) are not visible to the client.
#[test]
fn result_columns_compare_client_visible_types() {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan};

    let plan = |fields: Vec<Field>| {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(Schema::new(fields)).unwrap()),
        })
    };
    let columns = |fields| super::result_columns(&plan(fields)).unwrap();

    let int = columns(vec![Field::new("qty", DataType::Int32, false)]);
    assert_eq!(
        int,
        columns(vec![Field::new("qty", DataType::Int32, true)]),
        "nullability is not part of the row description"
    );
    assert_ne!(
        int,
        columns(vec![Field::new("qty", DataType::Int64, false)])
    );
    assert_ne!(
        int,
        columns(vec![Field::new("amount", DataType::Int32, false)])
    );
    assert_ne!(
        int,
        columns(vec![
            Field::new("qty", DataType::Int32, false),
            Field::new("note", DataType::Utf8, true),
        ])
    );
    assert_eq!(
        columns(vec![Field::new("label", DataType::Utf8, true)]),
        columns(vec![Field::new("label", DataType::Utf8View, true)]),
        "both are text to the client"
    );
}

/// Parses `sql` the way a connection does: FDW and subscription DDL become
/// their sentinel `SELECT`s first.
fn parse_rewritten(sql: &str) -> datafusion::sql::sqlparser::ast::Statement {
    use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;

    let sql = crate::federation::rewrite(sql)
        .unwrap()
        .unwrap_or_else(|| sql.to_string());
    let sql = crate::subscribe::sql::rewrite(&sql).unwrap().unwrap_or(sql);
    PostgresCompatibilityParser::new()
        .parse(&sql)
        .expect("statement parses")
        .remove(0)
}

fn user_error_message(error: &PgWireError) -> &str {
    match error {
        PgWireError::UserError(info) => &info.message,
        other => panic!("expected a user error, got {other:?}"),
    }
}

#[test]
fn a_disabled_feature_refuses_only_its_own_ddl() {
    let federation = super::DisabledFeatureHook {
        claims: crate::federation::is_ddl_sentinel,
        message: "foreign-data DDL is disabled on this server (--no-federation)",
    };
    let subscriptions = super::DisabledFeatureHook {
        claims: crate::subscribe::sql::is_ddl_sentinel,
        message: "subscriptions are disabled on this server (--no-subscriptions)",
    };
    let create_server = parse_rewritten(
        "CREATE SERVER s FOREIGN DATA WRAPPER adbc_fdw OPTIONS (driver 'postgresql')",
    );
    let drop_subscription = parse_rewritten("DROP SUBSCRIPTION IF EXISTS s");
    let select = parse_rewritten("SELECT 1");

    let error = federation
        .refuse::<()>(&create_server)
        .expect("claimed")
        .unwrap_err();
    assert_eq!(user_error_code(&error), "0A000");
    assert!(
        user_error_message(&error).contains("--no-federation"),
        "{error:?}"
    );
    let error = subscriptions
        .refuse::<()>(&drop_subscription)
        .expect("claimed")
        .unwrap_err();
    assert_eq!(user_error_code(&error), "0A000");
    assert!(
        user_error_message(&error).contains("--no-subscriptions"),
        "{error:?}"
    );

    // Each hook leaves the other feature's DDL and ordinary SQL alone.
    assert!(federation.refuse::<()>(&drop_subscription).is_none());
    assert!(subscriptions.refuse::<()>(&create_server).is_none());
    assert!(federation.refuse::<()>(&select).is_none());
    assert!(subscriptions.refuse::<()>(&select).is_none());
}

/// Statements that no block can stage keep a batch out of the implicit
/// transaction, so all of them must be recognized.
#[test]
fn split_statements_names_the_first_unstaged_statement() {
    for (sql, verb, has_write) in [
        ("SET ROLE a; SELECT 1", Some("SET ROLE"), false),
        ("SET ROLE NONE; SELECT 1", Some("SET ROLE"), false),
        ("SELECT 1; RESET ROLE", Some("RESET ROLE"), false),
        ("SELECT 1; GRANT SELECT ON t TO bob", Some("GRANT"), false),
        (
            "REVOKE SELECT ON t FROM bob; SELECT 1",
            Some("REVOKE"),
            false,
        ),
        ("ALTER ROLE bob LOGIN; SELECT 1", Some("ALTER ROLE"), false),
        (
            "CREATE POLICY p ON t USING (true); SELECT 1",
            Some("CREATE POLICY"),
            false,
        ),
        (
            "ALTER POLICY p ON t USING (true); SELECT 1",
            Some("ALTER POLICY"),
            false,
        ),
        ("DROP POLICY p ON t; SELECT 1", Some("DROP POLICY"), false),
        (
            "DELETE FROM t; GRANT SELECT ON t TO bob",
            Some("GRANT"),
            true,
        ),
        ("TRUNCATE t; RESET ROLE", Some("RESET ROLE"), true),
        ("UPDATE t SET a = 1; INSERT INTO t VALUES (1)", None, true),
        (
            "SET statement_timeout = 1; RESET statement_timeout",
            None,
            false,
        ),
        ("RESET ALL; SELECT 1", None, false),
    ] {
        let batch = super::split_statements(sql).unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(batch.statements.len(), 2, "{sql}");
        assert_eq!(batch.unstaged_verb, verb, "{sql}");
        assert_eq!(batch.has_write, has_write, "{sql}");
    }
}

/// The deadline the tests below give a control write. It only has to pass.
const TRANSPORT_CLEANUP: Duration = Duration::from_millis(20);
/// Fails a test whose control write is not bounded, instead of hanging it.
const TRANSPORT_TEST_LIMIT: Duration = Duration::from_secs(10);

/// A connection of `user_a` that may run one statement at a time, so a test
/// can tell whether a finished statement still holds its permit.
async fn transport_client(
    cleanup: Option<Duration>,
) -> (MockClient, Arc<ConnectionSession>, Arc<TransportControl>) {
    let factory = test_factory().await;
    let mut client = MockClient::new();
    let state = attach_session_with_limits(
        &factory,
        &mut client,
        "user_a",
        Limits {
            max_queries_per_user: 1,
            ..Limits::default()
        },
    )
    .await;
    let control = client
        .session_extensions()
        .get_or_insert_with(|| TransportControl::new(cleanup));
    (client, state, control)
}

fn assert_transport_expired(
    result: Result<PgWireResult<()>, tokio::time::error::Elapsed>,
    control: &TransportControl,
    last: Option<&PgWireBackendMessage>,
) {
    let error = result
        .unwrap_or_else(|_| panic!("the write after {last:?} is not bounded"))
        .expect_err("a blocked control write must fail");
    assert!(matches!(error, PgWireError::IoError(_)), "{error:?}");
    assert!(control.cleanup_timed_out());
    assert!(control.force_close_requested());
}

fn unnamed_parse(sql: &str) -> Parse {
    Parse::new(None, sql.to_string(), vec![])
}

fn unnamed_bind() -> Bind {
    Bind::new(None, None, vec![], vec![], vec![])
}

const THREE_ROWS: &str = "select * from generate_series(1, 3)";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_parse_complete() {
    let (inner, state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
    let mut client = StalledFlushClient::new(inner);
    let router = LakeSoulQueryRouter::new();
    let result = tokio::time::timeout(
        TRANSPORT_TEST_LIMIT,
        router.on_parse(&mut client, unnamed_parse(THREE_ROWS)),
    )
    .await;
    let last = client.inner.sent_messages().last();
    assert!(
        matches!(last, Some(PgWireBackendMessage::ParseComplete(_))),
        "{last:?}"
    );
    assert_transport_expired(result, &control, last);
    state
        .cancellation
        .begin_statement(None, None)
        .expect("the failed Parse returned its permit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_bind_complete() {
    let (mut inner, _state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
    let router = LakeSoulQueryRouter::new();
    router
        .on_parse(&mut inner, unnamed_parse(THREE_ROWS))
        .await
        .expect("parse");
    let mut client = StalledFlushClient::new(inner);
    let result = tokio::time::timeout(
        TRANSPORT_TEST_LIMIT,
        router.on_bind(&mut client, unnamed_bind()),
    )
    .await;
    let last = client.inner.sent_messages().last();
    assert!(
        matches!(last, Some(PgWireBackendMessage::BindComplete(_))),
        "{last:?}"
    );
    assert_transport_expired(result, &control, last);
}

/// Cover the remaining extended control writes, including a Flush with no
/// new frame. Each timeout must request a drop, not another error write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_describe_close_sync_and_flush() {
    use pgwire::messages::extendedquery::{Describe, Flush};

    let router = LakeSoulQueryRouter::new();
    for op in ["Describe", "Close", "Sync", "Flush"] {
        let (mut inner, _state, control) =
            transport_client(Some(TRANSPORT_CLEANUP)).await;
        router
            .on_parse(&mut inner, unnamed_parse(THREE_ROWS))
            .await
            .expect("parse");
        router
            .on_bind(&mut inner, unnamed_bind())
            .await
            .expect("bind");
        let mut client = StalledFlushClient::new(inner);
        let write = match op {
            "Describe" => router
                .on_describe(&mut client, Describe::new(TARGET_TYPE_BYTE_PORTAL, None)),
            "Close" => {
                router.on_close(&mut client, Close::new(TARGET_TYPE_BYTE_PORTAL, None))
            }
            "Sync" => router.on_sync(&mut client, PgSync::new()),
            "Flush" => router.on_flush(&mut client, Flush::new()),
            _ => unreachable!(),
        };
        let result = tokio::time::timeout(TRANSPORT_TEST_LIMIT, write).await;
        let last = client.inner.sent_messages().last();
        assert!(
            matches!(
                (op, last),
                ("Describe", Some(PgWireBackendMessage::RowDescription(_)))
                    | ("Close", Some(PgWireBackendMessage::CloseComplete(_)))
                    | ("Sync", Some(PgWireBackendMessage::ReadyForQuery(_)))
                    | ("Flush", Some(PgWireBackendMessage::BindComplete(_)))
            ),
            "{op}: {last:?}"
        );
        assert_transport_expired(result, &control, last);
    }
}

/// `Execute` ends in `CommandComplete`, or in `PortalSuspended` when the client
/// asked for fewer rows than the portal has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_the_end_of_execute() {
    for max_rows in [0, 1] {
        let (mut inner, state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
        let router = LakeSoulQueryRouter::new();
        router
            .on_parse(&mut inner, unnamed_parse(THREE_ROWS))
            .await
            .expect("parse");
        router
            .on_bind(&mut inner, unnamed_bind())
            .await
            .expect("bind");
        let mut client = StalledFlushClient::new(inner);
        let result = tokio::time::timeout(
            TRANSPORT_TEST_LIMIT,
            router.on_execute(&mut client, Execute::new(None, max_rows)),
        )
        .await;
        let last = client.inner.sent_messages().last();
        match last {
            Some(PgWireBackendMessage::CommandComplete(_)) if max_rows == 0 => {}
            Some(PgWireBackendMessage::PortalSuspended(_)) if max_rows == 1 => {}
            _ => panic!("max_rows={max_rows}: unexpected {last:?}"),
        }
        assert_transport_expired(result, &control, last);
        state
            .cancellation
            .begin_statement(None, None)
            .expect("the failed Execute returned its permit");
    }
}

/// A client that reads its responses is not affected by the deadline: a
/// suspended portal still resumes and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_leaves_a_reading_client_alone() {
    let (mut client, _state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
    let router = LakeSoulQueryRouter::new();
    router
        .on_parse(&mut client, unnamed_parse(THREE_ROWS))
        .await
        .expect("parse");
    router
        .on_bind(&mut client, unnamed_bind())
        .await
        .expect("bind");
    for max_rows in [1, 0] {
        router
            .on_execute(&mut client, Execute::new(None, max_rows))
            .await
            .expect("execute");
    }
    // The protocol's own type bytes.
    let sent: String = client
        .sent_messages()
        .iter()
        .map(|message| match message {
            PgWireBackendMessage::ParseComplete(_) => '1',
            PgWireBackendMessage::BindComplete(_) => '2',
            PgWireBackendMessage::DataRow(_) => 'D',
            PgWireBackendMessage::PortalSuspended(_) => 's',
            PgWireBackendMessage::CommandComplete(_) => 'C',
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(sent, "12DsDDC");
    assert!(!control.force_close_requested());
}

/// The `COPY` is over once its write has finished. A client that does not read
/// `CommandComplete` holds neither the permit, even without a cleanup deadline,
/// nor the power to turn the finished write into a failed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_copy_in_succeeds_before_its_final_response() {
    use pgwire::api::copy::CopyHandler;
    use pgwire::messages::copy::CopyDone;

    for cleanup in [None, Some(TRANSPORT_CLEANUP)] {
        let (inner, state, control) = transport_client(cleanup).await;
        let execution = crate::copy_in::open_empty_copy(&inner, Arc::clone(&state));
        let report = execution.report().expect("the COPY is running");
        let mut client = StalledFlushClient::new(inner);
        let router = LakeSoulQueryRouter::new();
        let mut done = router.on_copy_done(&mut client, CopyDone::new());
        if cleanup.is_some() {
            let result = tokio::time::timeout(TRANSPORT_TEST_LIMIT, done).await;
            let last = client.inner.sent_messages().last();
            assert_transport_expired(result, &control, last);
        } else {
            // Everything before the blocked flush is ready at once, so one
            // poll reaches it.
            assert!(futures::poll!(&mut done).is_pending());
            assert!(!control.force_close_requested());
        }
        assert!(report.is_finished(), "cleanup={cleanup:?}");
        assert_eq!(
            report.outcome(),
            crate::limits::StatementOutcome::Completed,
            "cleanup={cleanup:?}"
        );
        state
            .cancellation
            .begin_statement(None, None)
            .expect("the finished COPY returned its permit");
    }
}

const COPY_OUT: &str = "COPY (SELECT 1 AS x) TO STDOUT";

/// Whether a `COPY ... TO STDOUT` has sent its rows and now ends.
fn ends_copy_out(message: &PgWireBackendMessage) -> bool {
    matches!(
        message,
        PgWireBackendMessage::CopyDone(_) | PgWireBackendMessage::CommandComplete(_)
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_simple_copy_out() {
    let (inner, state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
    let mut client = StalledFlushClient::stalled_at(inner, ends_copy_out);
    let router = LakeSoulQueryRouter::new();
    let result = tokio::time::timeout(
        TRANSPORT_TEST_LIMIT,
        router.on_query(&mut client, Query::new(COPY_OUT.to_string())),
    )
    .await;
    let last = client.inner.sent_messages().last();
    assert!(
        matches!(last, Some(PgWireBackendMessage::CopyDone(_))),
        "{last:?}"
    );
    assert_transport_expired(result, &control, last);
    state
        .cancellation
        .begin_statement(None, None)
        .expect("the failed COPY returned its permit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_cleanup_bounds_extended_copy_out() {
    let (mut inner, state, control) = transport_client(Some(TRANSPORT_CLEANUP)).await;
    let router = LakeSoulQueryRouter::new();
    router
        .on_parse(&mut inner, unnamed_parse(COPY_OUT))
        .await
        .expect("parse");
    router
        .on_bind(&mut inner, unnamed_bind())
        .await
        .expect("bind");
    let mut client = StalledFlushClient::stalled_at(inner, ends_copy_out);
    let result = tokio::time::timeout(
        TRANSPORT_TEST_LIMIT,
        router.on_execute(&mut client, Execute::new(None, 0)),
    )
    .await;
    let last = client.inner.sent_messages().last();
    assert!(
        matches!(last, Some(PgWireBackendMessage::CopyDone(_))),
        "{last:?}"
    );
    assert_transport_expired(result, &control, last);
    state
        .cancellation
        .begin_statement(None, None)
        .expect("the failed COPY returned its permit");
}

fn simple_query_packet(sql: &str) -> Vec<u8> {
    let mut packet = Vec::with_capacity(sql.len() + 6);
    packet.push(b'Q');
    packet.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
    packet.extend_from_slice(sql.as_bytes());
    packet.push(0);
    packet
}

/// Serves one started connection over TCP with the given cleanup deadline.
async fn transport_socket(
    cleanup_ms: u64,
) -> (
    tokio::net::TcpStream,
    Arc<crate::limits::ServerLimits>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    use tokio::io::AsyncWriteExt;

    let factory = test_factory().await;
    let server_limits = crate::limits::ServerLimits::new(Limits {
        max_connections: 4,
        max_queries_per_user: 4,
        max_concurrent_queries: 4,
        transport_cleanup_timeout_ms: cleanup_ms,
        ..Limits::default()
    });
    let cleanup = server_limits.transport_cleanup_timeout();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind test listener");
    let addr = listener.local_addr().expect("listener address");
    let handlers = Arc::new(super::LakeSoulHandlers::new(
        factory,
        Arc::clone(&server_limits),
    ));
    let server = tokio::spawn(crate::transport::serve_listener(
        listener, handlers, None, None, cleanup,
    ));
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(&startup_packet("user_a", "default"))
        .await
        .expect("startup");
    tokio::time::timeout(TRANSPORT_TEST_LIMIT, read_until_ready(&mut stream))
        .await
        .expect("startup must finish promptly")
        .expect("startup response");
    assert_eq!(server_limits.state().connection_count(), 1);
    (stream, server_limits, server)
}

/// More than the socket buffers on both ends of a loopback connection hold.
const ONE_LARGE_ROW: &str = "SELECT repeat('x', 16777216)";

/// The row fits the server's write buffer, so the statement is done producing
/// when `CommandComplete` has to wait for the socket. That wait must end in a
/// forced close that frees the connection and its statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transport_cleanup_closes_a_client_stalled_on_one_large_row() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut stream, server_limits, server) = transport_socket(100).await;
    stream
        .write_all(&simple_query_packet(ONE_LARGE_ROW))
        .await
        .expect("send query");
    // Read up to the row, so that the wait below starts with the row's send
    // and does not include planning.
    tokio::time::timeout(3 * TRANSPORT_TEST_LIMIT, async {
        assert_eq!(stream.read_u8().await.expect("frame type"), b'T');
        let length = stream.read_u32().await.expect("frame length");
        let mut description = vec![0; length as usize - 4];
        stream
            .read_exact(&mut description)
            .await
            .expect("row description");
        assert_eq!(stream.read_u8().await.expect("frame type"), b'D');
    })
    .await
    .expect("the row must arrive");

    tokio::time::timeout(TRANSPORT_TEST_LIMIT, async {
        while server_limits.state().connection_count() != 0
            || server_limits.state().total_query_count() != 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the connection and its statement must be released");
    server.abort();
}

/// The same row reaches a client that reads it, and the connection stays up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transport_cleanup_delivers_one_large_row_to_a_reader() {
    use tokio::io::AsyncWriteExt;

    let (mut stream, server_limits, server) = transport_socket(30_000).await;
    for sql in [ONE_LARGE_ROW, "SELECT 1"] {
        stream
            .write_all(&simple_query_packet(sql))
            .await
            .expect("send query");
        tokio::time::timeout(3 * TRANSPORT_TEST_LIMIT, read_until_ready(&mut stream))
            .await
            .expect("the response must finish")
            .expect("query response");
    }
    assert_eq!(server_limits.state().connection_count(), 1);
    server.abort();
}

/// A `MockClient` whose flushes stop completing, modelling a client that has
/// stopped reading once the socket send buffer is full.
struct StalledFlushClient {
    inner: MockClient,
    /// Whether the flush after this message is the one that never completes.
    stalls: fn(&PgWireBackendMessage) -> bool,
}

impl StalledFlushClient {
    fn new(inner: MockClient) -> Self {
        Self::stalled_at(inner, |_| true)
    }

    fn stalled_at(inner: MockClient, stalls: fn(&PgWireBackendMessage) -> bool) -> Self {
        Self { inner, stalls }
    }
}

impl ClientInfo for StalledFlushClient {
    fn socket_addr(&self) -> std::net::SocketAddr {
        self.inner.socket_addr()
    }

    fn is_secure(&self) -> bool {
        self.inner.is_secure()
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.inner.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.inner.set_protocol_version(version);
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.inner.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.inner.set_pid_and_secret_key(pid, secret_key);
    }

    fn state(&self) -> PgWireConnectionState {
        self.inner.state()
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        self.inner.set_state(new_state);
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.inner.transaction_status()
    }

    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        self.inner.set_transaction_status(new_status);
    }

    fn metadata(&self) -> &HashMap<String, String> {
        self.inner.metadata()
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        self.inner.metadata_mut()
    }

    fn session_extensions(&self) -> &SessionExtensions {
        self.inner.session_extensions()
    }

    fn sni_server_name(&self) -> Option<&str> {
        self.inner.sni_server_name()
    }

    fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
        self.inner.client_certificates()
    }
}

impl ClientPortalStore for StalledFlushClient {
    type PortalStore = <MockClient as ClientPortalStore>::PortalStore;

    fn portal_store(&self) -> &Self::PortalStore {
        self.inner.portal_store()
    }
}

impl Sink<PgWireBackendMessage> for StalledFlushClient {
    type Error = std::io::Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_ready(cx)
    }

    fn start_send(
        self: Pin<&mut Self>,
        item: PgWireBackendMessage,
    ) -> Result<(), Self::Error> {
        Pin::new(&mut self.get_mut().inner).start_send(item)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        match self.inner.sent_messages().last() {
            Some(message) if !(self.stalls)(message) => Poll::Ready(Ok(())),
            _ => Poll::Pending,
        }
    }

    fn poll_close(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }
}

/// A final `ReadyForQuery` flush that the client stops reading must be bounded
/// by the transport cleanup deadline, not by the execution deadline (which
/// already ended when the statement completed).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_ready_for_query_is_bounded_by_transport_cleanup() {
    let factory = test_factory().await;
    let mut inner = MockClient::new();
    let _state = attach_session(&factory, &mut inner, "user_a").await;
    inner
        .session_extensions()
        .insert(crate::transport::TransportControl::new(Some(
            std::time::Duration::from_millis(20),
        )));
    let control = inner
        .session_extensions()
        .get::<crate::transport::TransportControl>()
        .expect("transport control");
    let mut client = StalledFlushClient::new(inner);
    let router = LakeSoulQueryRouter::new();

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        <LakeSoulQueryRouter as SimpleQueryHandler>::on_query(
            &router,
            &mut client,
            Query::new("select 1".to_string()),
        ),
    )
    .await
    .expect("the blocked final response must not hang");
    let error = result.expect_err("a blocked ReadyForQuery must fail");
    assert!(matches!(error, PgWireError::IoError(_)), "{error:?}");
    assert!(control.cleanup_timed_out());
    assert!(control.force_close_requested());
}

fn startup_packet(user: &str, database: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608u32.to_be_bytes());
    for (name, value) in [("user", user), ("database", database)] {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut packet = Vec::with_capacity(body.len() + 4);
    packet.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    packet.extend_from_slice(&body);
    packet
}

async fn read_until_ready(stream: &mut tokio::net::TcpStream) -> std::io::Result<()> {
    use tokio::io::AsyncReadExt;
    loop {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).await?;
        let length = u32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; length.saturating_sub(4)];
        stream.read_exact(&mut body).await?;
        if header[0] == b'Z' {
            return Ok(());
        }
    }
}

/// A client that never reads after sending a large query must not keep the
/// connection, its statement slot, or its buffers alive once the execution
/// deadline expires and the error response cannot be flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_reader_is_force_closed_after_statement_and_cleanup_timeouts() {
    use tokio::io::AsyncWriteExt;

    let factory = test_factory().await;
    let limits = crate::limits::Limits {
        max_connections: 4,
        max_queries_per_user: 4,
        max_concurrent_queries: 4,
        transport_cleanup_timeout_ms: 100,
        ..crate::limits::Limits::default()
    };
    let server_limits = crate::limits::ServerLimits::new(limits);
    let cleanup = server_limits.transport_cleanup_timeout();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind test listener");
    let addr = listener.local_addr().expect("listener address");
    let handlers = Arc::new(super::LakeSoulHandlers::new(
        Arc::clone(&factory),
        Arc::clone(&server_limits),
    ));
    let server = tokio::spawn(crate::transport::serve_listener(
        listener, handlers, None, None, cleanup,
    ));

    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    stream
        .write_all(&startup_packet("user_a", "default"))
        .await
        .expect("startup");
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        read_until_ready(&mut stream),
    )
    .await
    .expect("startup must finish promptly")
    .expect("startup response");
    assert_eq!(server_limits.state().connection_count(), 1);

    let sql = "SET statement_timeout = '200ms'; SELECT repeat('x', 4096) FROM generate_series(1, 100000)";
    let mut message = Vec::with_capacity(sql.len() + 6);
    message.push(b'Q');
    message.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
    message.extend_from_slice(sql.as_bytes());
    message.push(0);
    stream.write_all(&message).await.expect("send query");
    // Do not read: the result fills the socket, the execution deadline fires,
    // and the error response cannot be flushed. The cleanup deadline must then
    // destroy the connection.
    let started = std::time::Instant::now();
    loop {
        if server_limits.state().connection_count() == 0
            && server_limits.state().total_query_count() == 0
        {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "connection or statement slot was not released: connections={}, statements={}",
            server_limits.state().connection_count(),
            server_limits.state().total_query_count()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "forced close took {:?}",
        started.elapsed()
    );
    server.abort();
    drop(stream);
}
