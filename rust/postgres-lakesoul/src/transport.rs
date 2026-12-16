// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Transport cleanup deadlines, forced connection closure, and the TCP accept
//! loop for the PostgreSQL endpoint.
//!
//! Execution deadlines bound the work a statement does and the rows it sends.
//! They do not bound the final control response, an error response, or a
//! `flush` after an execution has ended: a client that stops reading can keep
//! those writes pending forever. This module gives every connection a separate
//! finite cleanup phase. When it expires, the connection task drops the
//! socket, its buffers, and all per-connection state instead of waiting for a
//! graceful close.
//!
//! The connection loop is owned here rather than delegated to
//! `datafusion-postgres::serve_with_handlers`, because pgwire's private loop
//! has no place to bound `process_error` or discard the socket on expiry.

use std::fs::File;
use std::io::{BufReader, Error as IoError, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datafusion_postgres::pgwire::api::auth::StartupHandler;
use datafusion_postgres::pgwire::api::cancel::CancelHandler;
use datafusion_postgres::pgwire::api::copy::CopyHandler;
use datafusion_postgres::pgwire::api::query::{
    ExtendedQueryHandler, SimpleQueryHandler, send_ready_for_query,
};
use datafusion_postgres::pgwire::api::{
    ClientInfo, ErrorHandler, PgWireConnectionState, PgWireServerHandlers,
};
use datafusion_postgres::pgwire::error::{
    ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR,
};
use datafusion_postgres::pgwire::messages::PgWireFrontendMessage;
use datafusion_postgres::pgwire::tokio::TlsAcceptor;
use datafusion_postgres::pgwire::tokio::server::{
    PgWireMessageServerCodec, negotiate_tls, process_error,
};
use datafusion_postgres::{ServerOptions, TcpKeepalive, set_tcp_keepalive};
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;
use tokio_util::codec::Framed;
use tracing::{debug, info, warn};

const STARTUP_TIMEOUT_MILLIS: u64 = 60_000;

/// Counts cleanup phases that exceeded the transport cleanup deadline.
pub const TRANSPORT_CLEANUP_TIMEOUT_TOTAL: &str =
    "lakesoul_transport_cleanup_timeout_total";
/// Counts connections destroyed by the transport safeguard, grouped by reason.
pub const FORCED_CLOSURES_TOTAL: &str = "lakesoul_forced_closures_total";

/// Registers the transport metrics, including zero-valued series.
pub fn register_transport_metrics() {
    metrics::describe_counter!(
        TRANSPORT_CLEANUP_TIMEOUT_TOTAL,
        "Final control responses, error delivery, or flushes that exceeded the transport cleanup deadline"
    );
    metrics::describe_counter!(
        FORCED_CLOSURES_TOTAL,
        "Connections destroyed directly by the transport safeguard, grouped by reason"
    );
    metrics::counter!(TRANSPORT_CLEANUP_TIMEOUT_TOTAL).increment(0);
    for reason in ["transport_cleanup_timeout", "cleanup_write_error"] {
        metrics::counter!(FORCED_CLOSURES_TOTAL, "reason" => reason).increment(0);
    }
}

/// Per-connection transport state shared with the handlers.
///
/// The connection loop installs one in `SessionExtensions` before the first
/// startup message; handlers retrieve it through [`transport_control`].
#[derive(Debug)]
pub struct TransportControl {
    cleanup_timeout: Option<Duration>,
    force_close: AtomicBool,
    cleanup_timed_out: AtomicBool,
}

impl TransportControl {
    pub fn new(cleanup_timeout: Option<Duration>) -> Self {
        Self {
            cleanup_timeout,
            force_close: AtomicBool::new(false),
            cleanup_timed_out: AtomicBool::new(false),
        }
    }

    pub fn cleanup_timeout(&self) -> Option<Duration> {
        self.cleanup_timeout
    }

    pub fn request_force_close(&self, reason: &'static str) {
        if !self.force_close.swap(true, Ordering::AcqRel) {
            metrics::counter!(FORCED_CLOSURES_TOTAL, "reason" => reason).increment(1);
        }
    }

    pub fn force_close_requested(&self) -> bool {
        self.force_close.load(Ordering::Acquire)
    }

    /// Records a cleanup deadline expiry and requests that the connection loop
    /// drop the socket without trying to send another response.
    pub fn record_cleanup_timeout(&self) {
        self.cleanup_timed_out.store(true, Ordering::Release);
        metrics::counter!(TRANSPORT_CLEANUP_TIMEOUT_TOTAL).increment(1);
        self.request_force_close("transport_cleanup_timeout");
    }

    #[cfg(test)]
    pub fn cleanup_timed_out(&self) -> bool {
        self.cleanup_timed_out.load(Ordering::Acquire)
    }
}

/// The transport control installed on `client`, when the production connection
/// loop is handling it. Embedded tests that call handlers directly have none
/// and keep the previous unbounded behavior.
pub fn transport_control<C>(client: &C) -> Option<Arc<TransportControl>>
where
    C: ClientInfo + ?Sized,
{
    client.session_extensions().get::<TransportControl>()
}

fn cleanup_timeout_error() -> PgWireError {
    PgWireError::IoError(IoError::new(
        ErrorKind::TimedOut,
        "transport cleanup deadline expired",
    ))
}

/// Runs a final control write, error response, or flush under the connection's
/// cleanup deadline. On expiry the deadline is recorded and the connection is
/// marked for immediate destruction; the caller's error is never written by
/// the normal error path because the connection loop checks the flag first.
pub async fn run_with_cleanup<T, F>(
    control: Option<&TransportControl>,
    future: F,
) -> PgWireResult<T>
where
    F: Future<Output = PgWireResult<T>>,
{
    match control
        .and_then(|control| control.cleanup_timeout().map(|timeout| (control, timeout)))
    {
        Some((control, timeout)) => match tokio::time::timeout(timeout, future).await {
            Ok(result) => result,
            Err(_) => {
                control.record_cleanup_timeout();
                Err(cleanup_timeout_error())
            }
        },
        None => future.await,
    }
}

/// Serves the PostgreSQL wire protocol using LakeSoul's connection loop.
pub async fn serve<H>(
    handlers: Arc<H>,
    opts: &ServerOptions,
    cleanup_timeout: Option<Duration>,
) -> Result<(), IoError>
where
    H: PgWireServerHandlers + Sync + Send + 'static,
{
    let tls_acceptor = build_tls_acceptor(opts)?;
    let server_addr = format!("{}:{}", opts.host(), opts.port());
    let listener = TcpListener::bind(&server_addr).await?;
    if tls_acceptor.is_some() {
        info!("Listening on {server_addr} with TLS encryption");
    } else {
        info!("Listening on {server_addr} (unencrypted)");
    }
    serve_listener(
        listener,
        handlers,
        tls_acceptor,
        *opts.tcp_keepalive(),
        cleanup_timeout,
    )
    .await
}

/// Accepts connections until the listener is closed. Kept separate from
/// [`serve`] so socket tests can bind an ephemeral port.
pub(crate) async fn serve_listener<H>(
    listener: TcpListener,
    handlers: Arc<H>,
    tls_acceptor: Option<TlsAcceptor>,
    tcp_keepalive: Option<TcpKeepalive>,
    cleanup_timeout: Option<Duration>,
) -> Result<(), IoError>
where
    H: PgWireServerHandlers + Sync + Send + 'static,
{
    loop {
        match listener.accept().await {
            Ok((socket, addr)) => {
                // A connection without keepalive still works; it only loses
                // dead-peer detection, so a failure is not a reason to refuse
                // the client.
                if let Some(keepalive) = tcp_keepalive
                    && let Err(error) = set_tcp_keepalive(&socket, keepalive)
                {
                    warn!("Failed to enable TCP keepalive for {addr}: {error}");
                }
                let handlers = Arc::clone(&handlers);
                let tls_acceptor = tls_acceptor.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        serve_connection(socket, tls_acceptor, handlers, cleanup_timeout)
                            .await
                    {
                        warn!("Error processing socket from {addr}: {error}");
                    }
                });
            }
            Err(error) => {
                warn!("Error accept socket: {error}");
            }
        }
    }
}

fn build_tls_acceptor(opts: &ServerOptions) -> Result<Option<TlsAcceptor>, IoError> {
    let (Some(cert_path), Some(key_path)) = (opts.tls_cert_path(), opts.tls_key_path())
    else {
        debug!("TLS not configured. Running without encryption.");
        return Ok(None);
    };
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certificates = rustls_pemfile::certs(&mut BufReader::new(File::open(cert_path)?))
        .collect::<Result<Vec<_>, _>>()?;
    let mut key_reader = BufReader::new(File::open(key_path)?);
    let mut keys = rustls_pemfile::pkcs8_private_keys(&mut key_reader);
    let key = keys
        .next()
        .transpose()?
        .ok_or_else(|| IoError::new(ErrorKind::InvalidInput, "No private key found"))?;
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, rustls::pki_types::PrivateKeyDer::from(key))
        .map_err(|error| IoError::new(ErrorKind::InvalidInput, error))?;
    Ok(Some(TlsAcceptor::from(Arc::new(config))))
}

async fn serve_connection<H>(
    tcp_socket: TcpStream,
    tls_acceptor: Option<TlsAcceptor>,
    handlers: Arc<H>,
    cleanup_timeout: Option<Duration>,
) -> Result<(), IoError>
where
    H: PgWireServerHandlers,
{
    // The startup timeout applies both to TLS negotiation and to waiting for
    // the startup handshake; after startup, an idle connection is bounded by
    // the connection limit and TCP keepalive instead of a query deadline.
    let startup_timeout = sleep(Duration::from_millis(STARTUP_TIMEOUT_MILLIS));
    tokio::pin!(startup_timeout);
    let socket = tokio::select! {
        _ = &mut startup_timeout => return Ok(()),
        socket = negotiate_tls(tcp_socket, tls_acceptor) => socket?,
    };
    let Some(mut socket) = socket else {
        // Direct TLS request when no TLS acceptor is configured.
        return Ok(());
    };
    let control = socket
        .session_extensions()
        .get_or_insert_with(|| TransportControl::new(cleanup_timeout));

    let startup_handler = handlers.startup_handler();
    let simple_query_handler = handlers.simple_query_handler();
    let extended_query_handler = handlers.extended_query_handler();
    let copy_handler = handlers.copy_handler();
    let cancel_handler = handlers.cancel_handler();
    let error_handler = handlers.error_handler();

    loop {
        let message = if matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup
                | PgWireConnectionState::AuthenticationInProgress
        ) {
            tokio::select! {
                _ = &mut startup_timeout => None,
                message = socket.next() => message,
            }
        } else {
            socket.next().await
        };

        let Some(Ok(message)) = message else {
            break;
        };
        if matches!(message, PgWireFrontendMessage::Terminate(_)) {
            break;
        }
        let is_extended_query = match socket.state() {
            PgWireConnectionState::CopyInProgress(is_extended_query) => is_extended_query,
            _ => message.is_extended_query(),
        };
        let is_cancel_request =
            matches!(message, PgWireFrontendMessage::CancelRequest(_));

        let result = process_frontend_message(
            message,
            &mut socket,
            startup_handler.clone(),
            simple_query_handler.clone(),
            extended_query_handler.clone(),
            copy_handler.clone(),
            cancel_handler.clone(),
            &control,
        )
        .await;

        match result {
            Ok(()) => {}
            Err(mut error) => {
                error_handler.on_error(&socket, &mut error);
                let is_fatal = error.is_fatal();
                if control.force_close_requested() {
                    debug!("closing connection after transport cleanup timeout");
                    break;
                }
                let processed = match control.cleanup_timeout() {
                    Some(timeout) => {
                        match tokio::time::timeout(
                            timeout,
                            process_error(&mut socket, error, is_extended_query),
                        )
                        .await
                        {
                            Ok(result) => result.inspect_err(|_| {
                                control.request_force_close("cleanup_write_error");
                            }),
                            Err(_) => {
                                control.record_cleanup_timeout();
                                break;
                            }
                        }
                    }
                    None => process_error(&mut socket, error, is_extended_query)
                        .await
                        .inspect_err(|_| {
                            control.request_force_close("cleanup_write_error");
                        }),
                };
                match processed {
                    Ok(()) => {
                        // A FATAL error ends the session, as in PostgreSQL.
                        // Breaking drops the socket instead of waiting for the
                        // client to close its half.
                        if is_fatal {
                            break;
                        }
                    }
                    Err(error) => {
                        warn!("Failed to send error response: {error}");
                        break;
                    }
                }
            }
        }

        if control.force_close_requested() {
            break;
        }
        if is_cancel_request {
            break;
        }
    }

    // Returning drops `Framed`, its write buffer, the TLS/TCP stream, and the
    // session extensions. `ConnectionSession`, `QueryCancellation`,
    // `ConnectionPermit`, and the portal store release their resources on
    // drop; no graceful flush/shutdown is attempted.
    Ok(())
}

/// Mirror of pgwire's per-message dispatch with the final simple-COPY
/// `ReadyForQuery` bounded by the transport cleanup deadline.
#[allow(clippy::too_many_arguments)]
async fn process_frontend_message<S, A, Q, EQ, C, CR>(
    message: PgWireFrontendMessage,
    socket: &mut Framed<S, PgWireMessageServerCodec<EQ::Statement>>,
    authenticator: Arc<A>,
    query_handler: Arc<Q>,
    extended_query_handler: Arc<EQ>,
    copy_handler: Arc<C>,
    cancel_handler: Arc<CR>,
    control: &TransportControl,
) -> PgWireResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static,
    A: StartupHandler,
    Q: SimpleQueryHandler,
    EQ: ExtendedQueryHandler,
    C: CopyHandler,
    CR: CancelHandler,
{
    // CancelRequest is from a dedicated connection, process it and close it.
    if let PgWireFrontendMessage::CancelRequest(cancel) = message {
        cancel_handler.on_cancel_request(cancel).await;
        run_with_cleanup(Some(control), async {
            socket.close().await.map_err(PgWireError::from)
        })
        .await?;
        return Ok(());
    }

    match socket.state() {
        PgWireConnectionState::AwaitingStartup
        | PgWireConnectionState::AuthenticationInProgress => {
            authenticator.on_startup(socket, message).await?;
        }
        // From Postgres docs:
        // When an error is detected while processing any extended-query
        // message, the backend issues ErrorResponse, then reads and discards
        // messages until a Sync is reached, then issues ReadyForQuery and
        // returns to normal message processing.
        PgWireConnectionState::AwaitingSync => {
            if let PgWireFrontendMessage::Sync(sync) = message {
                extended_query_handler.on_sync(socket, sync).await?;
                socket.set_state(PgWireConnectionState::ReadyForQuery);
            }
        }
        PgWireConnectionState::CopyInProgress(is_extended_query) => {
            match message {
                PgWireFrontendMessage::CopyData(copy_data) => {
                    copy_handler.on_copy_data(socket, copy_data).await?;
                }
                PgWireFrontendMessage::CopyDone(copy_done) => {
                    let result = copy_handler.on_copy_done(socket, copy_done).await;
                    if !is_extended_query {
                        // If the copy was initiated from a simple protocol
                        // query, leave CopyInProgress before returning the
                        // error in order to resume normal operation after
                        // handling it in process_error.
                        socket.set_state(PgWireConnectionState::ReadyForQuery);
                    }
                    match result {
                        Ok(()) => {
                            if !is_extended_query {
                                let transaction_status = socket.transaction_status();
                                run_with_cleanup(
                                    Some(control),
                                    send_ready_for_query(socket, transaction_status),
                                )
                                .await?;
                            } else {
                                // Extended COPY ends with Sync; route there so
                                // on_sync sends ReadyForQuery.
                                socket.set_state(PgWireConnectionState::AwaitingSync);
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
                PgWireFrontendMessage::CopyFail(copy_fail) => {
                    let error = copy_handler.on_copy_fail(socket, copy_fail).await;
                    if !is_extended_query {
                        socket.set_state(PgWireConnectionState::ReadyForQuery);
                    }
                    return Err(error);
                }
                // Like PostgreSQL, ignore Flush and Sync during copy-in.
                PgWireFrontendMessage::Flush(_) | PgWireFrontendMessage::Sync(_) => {}
                _ => {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "08P01".to_owned(),
                        "unexpected message type during COPY".to_owned(),
                    ))));
                }
            }
        }
        _ => match message {
            PgWireFrontendMessage::Query(query) => {
                query_handler.on_query(socket, query).await?;
            }
            PgWireFrontendMessage::Parse(parse) => {
                extended_query_handler.on_parse(socket, parse).await?;
            }
            PgWireFrontendMessage::Bind(bind) => {
                extended_query_handler.on_bind(socket, bind).await?;
            }
            PgWireFrontendMessage::Execute(execute) => {
                extended_query_handler.on_execute(socket, execute).await?;
            }
            PgWireFrontendMessage::Describe(describe) => {
                extended_query_handler.on_describe(socket, describe).await?;
            }
            PgWireFrontendMessage::Flush(flush) => {
                extended_query_handler.on_flush(socket, flush).await?;
            }
            PgWireFrontendMessage::Sync(sync) => {
                extended_query_handler.on_sync(socket, sync).await?;
            }
            PgWireFrontendMessage::Close(close) => {
                extended_query_handler.on_close(socket, close).await?;
            }
            _ => {}
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cleanup_deadline_bounds_a_blocked_write_and_requests_close() {
        let control = TransportControl::new(Some(Duration::from_millis(20)));
        let error = run_with_cleanup(Some(&control), async {
            std::future::pending::<PgWireResult<()>>().await
        })
        .await
        .expect_err("a blocked cleanup write must time out");
        assert!(matches!(error, PgWireError::IoError(_)));
        assert!(control.cleanup_timed_out());
        assert!(control.force_close_requested());
    }

    #[tokio::test]
    async fn successful_cleanup_does_not_mark_the_connection() {
        let control = TransportControl::new(Some(Duration::from_secs(1)));
        run_with_cleanup(Some(&control), async { Ok(()) })
            .await
            .expect("a quick write completes");
        assert!(!control.cleanup_timed_out());
        assert!(!control.force_close_requested());
    }

    #[tokio::test]
    async fn disabled_cleanup_deadline_leaves_the_future_unchanged() {
        let control = TransportControl::new(None);
        run_with_cleanup(Some(&control), async { Ok(7) })
            .await
            .expect("no deadline installed");
        assert!(!control.force_close_requested());
    }
}
