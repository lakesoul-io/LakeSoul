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
//! Responses that mix rows and control frames go through [`ControlWriter`],
//! which applies the cleanup deadline to the control frames alone.

use std::collections::VecDeque;
use std::io::{Error as IoError, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire::api::cancel::CancelHandler;
use datafusion_postgres::pgwire::api::copy::CopyHandler;
use datafusion_postgres::pgwire::api::query::send_ready_for_query;
use datafusion_postgres::pgwire::api::{
    ClientInfo, DEFAULT_NAME, ErrorHandler, PgWireConnectionState, PgWireServerHandlers,
};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::PgWireFrontendMessage;
use datafusion_postgres::pgwire::messages::extendedquery::{
    TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use datafusion_postgres::pgwire::tokio::TlsAcceptor;
use datafusion_postgres::pgwire::tokio::server::{
    negotiate_tls, process_error, process_message,
};
use datafusion_postgres::{TcpKeepalive, set_tcp_keepalive};
use futures::{SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::cancel::with_cancellation;
use crate::copy_in::abort_copy;
use crate::server::connection_session;
use crate::transaction::{
    PipelineStart, abort_implicit_transaction, begin_pipeline, pipeline_start,
};

mod control;

pub(crate) use control::ControlWriter;

const STARTUP_TIMEOUT_MILLIS: u64 = 60_000;

/// Messages [`sync_is_next`] reads ahead at most.
const MAX_READ_AHEAD: usize = 8;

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

    /// Records a cleanup deadline expiry, once per connection, and requests
    /// that the connection loop drop the socket without trying to send another
    /// response.
    pub fn record_cleanup_timeout(&self) {
        if !self.cleanup_timed_out.swap(true, Ordering::AcqRel) {
            metrics::counter!(TRANSPORT_CLEANUP_TIMEOUT_TOTAL).increment(1);
        }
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
/// A connection already marked for destruction fails here without another wait.
pub async fn run_with_cleanup<T, F>(
    control: Option<&TransportControl>,
    future: F,
) -> PgWireResult<T>
where
    F: Future<Output = PgWireResult<T>>,
{
    if control.is_some_and(TransportControl::force_close_requested) {
        return Err(cleanup_timeout_error());
    }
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
    server_addr: &str,
    tls_acceptor: Option<TlsAcceptor>,
    tcp_keepalive: Option<TcpKeepalive>,
    cleanup_timeout: Option<Duration>,
) -> Result<(), IoError>
where
    H: PgWireServerHandlers + Sync + Send + 'static,
{
    let listener = TcpListener::bind(server_addr).await?;
    if tls_acceptor.is_some() {
        info!("Listening on {server_addr} with TLS encryption");
    } else {
        info!("Listening on {server_addr} (unencrypted)");
    }
    serve_listener(
        listener,
        handlers,
        tls_acceptor,
        tcp_keepalive,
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

/// Whether the message after an `Execute` is the `Sync` that ends its group.
/// A valid `Close` is skipped, because some drivers close the portal before
/// `Sync` and it cannot fail. Returns `None` if the connection ends first.
///
/// The messages read here stay in `read_ahead` for the connection loop.
async fn sync_is_next<S, E>(
    messages: &mut S,
    read_ahead: &mut VecDeque<PgWireFrontendMessage>,
) -> Option<bool>
where
    S: Stream<Item = Result<PgWireFrontendMessage, E>> + Unpin,
{
    for index in 0..MAX_READ_AHEAD {
        if index == read_ahead.len() {
            read_ahead.push_back(messages.next().await?.ok()?);
        }
        match &read_ahead[index] {
            PgWireFrontendMessage::Close(close)
                if matches!(
                    close.target_type,
                    TARGET_TYPE_BYTE_PORTAL | TARGET_TYPE_BYTE_STATEMENT
                ) => {}
            PgWireFrontendMessage::Sync(_) => return Some(true),
            _ => return Some(false),
        }
    }
    Some(false)
}

/// Opens the implicit transaction of a pipeline if executing `portal` starts
/// one. Returns `false` if the connection ends first.
async fn start_pipeline<C, E>(
    client: &mut C,
    read_ahead: &mut VecDeque<PgWireFrontendMessage>,
    portal: &str,
) -> PgWireResult<bool>
where
    C: HookClient + Stream<Item = Result<PgWireFrontendMessage, E>> + Unpin,
{
    match pipeline_start(client, portal) {
        PipelineStart::No => return Ok(true),
        PipelineStart::Now => {}
        PipelineStart::UnlessAlone => {
            // To the client the statement is running, so a cancel request has
            // to find it. Waiting for the client uses no statement slot, and
            // `statement_timeout` starts with the work.
            let session = connection_session(client)?;
            let waiting = session.cancellation.begin_statement(None, None)?;
            waiting.discard();
            let next =
                with_cancellation(&waiting, sync_is_next(client, read_ahead)).await;
            session.cancellation.finish_execution(&waiting);
            match next.map_err(|interruption| interruption.error())? {
                Some(true) => return Ok(true),
                Some(false) => {}
                None => return Ok(false),
            }
        }
    }
    begin_pipeline(client).await?;
    Ok(true)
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
    let mut read_ahead = VecDeque::new();

    loop {
        let message = if let Some(message) = read_ahead.pop_front() {
            Some(Ok(message))
        } else if matches!(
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
        // After an error, an extended-query message skips to `Sync`. `Sync`
        // itself has nothing to skip: its error is followed by ReadyForQuery.
        let skips_to_sync = match socket.state() {
            PgWireConnectionState::CopyInProgress(is_extended_query) => is_extended_query,
            _ => {
                message.is_extended_query()
                    && !matches!(message, PgWireFrontendMessage::Sync(_))
            }
        };
        let started = match &message {
            PgWireFrontendMessage::Execute(execute)
                if matches!(socket.state(), PgWireConnectionState::ReadyForQuery) =>
            {
                let portal = execute.name.as_deref().unwrap_or(DEFAULT_NAME);
                start_pipeline(&mut socket, &mut read_ahead, portal).await
            }
            _ => Ok(true),
        };
        if matches!(started, Ok(false)) {
            break;
        }
        // pgwire discards what follows an extended COPY until `Sync`, although
        // the group goes on after `CopyDone`, so that path is handled here too.
        // pgwire writes directly to Framed in just two dispatch paths. Keep
        // cancellation and COPY execution outside the deadline, bounding only
        // the dedicated socket close and simple COPY's final ReadyForQuery.
        let result = match (socket.state(), message) {
            _ if let Err(error) = started => Err(error),
            (_, PgWireFrontendMessage::CancelRequest(cancel)) => {
                cancel_handler.on_cancel_request(cancel).await;
                run_with_cleanup(Some(&control), async {
                    socket.close().await.map_err(PgWireError::from)
                })
                .await
                .map_err(IoError::other)?;
                break;
            }
            (
                PgWireConnectionState::CopyInProgress(is_extended_query),
                PgWireFrontendMessage::CopyDone(done),
            ) => {
                let result = copy_handler.on_copy_done(&mut socket, done).await;
                // As in pgwire, leave COPY even on failure before process_error.
                socket.set_state(PgWireConnectionState::ReadyForQuery);
                match result {
                    Ok(()) if is_extended_query => Ok(()),
                    Ok(()) => {
                        let status = socket.transaction_status();
                        run_with_cleanup(
                            Some(&control),
                            send_ready_for_query(&mut socket, status),
                        )
                        .await
                    }
                    Err(error) => Err(error),
                }
            }
            (_, message) => {
                process_message(
                    message,
                    &mut socket,
                    startup_handler.clone(),
                    simple_query_handler.clone(),
                    extended_query_handler.clone(),
                    copy_handler.clone(),
                    cancel_handler.clone(),
                )
                .await
            }
        };

        match result {
            Ok(()) => {}
            Err(mut error) => {
                // The error ends an open COPY and an implicit transaction here,
                // not at `Sync`: their slot, locks and files must not wait for
                // the client. The COPY goes first, because its writer works
                // inside the transaction.
                if !control.force_close_requested() {
                    abort_copy(&socket).await;
                    abort_implicit_transaction(&mut socket).await;
                }
                error_handler.on_error(&socket, &mut error);
                let is_fatal = error.is_fatal();
                if control.force_close_requested() {
                    debug!("closing connection after transport cleanup timeout");
                    break;
                }
                let processed = run_with_cleanup(Some(&control), async {
                    process_error(&mut socket, error, skips_to_sync)
                        .await
                        .map_err(PgWireError::from)
                })
                .await;
                if let Err(error) = processed {
                    control.request_force_close("cleanup_write_error");
                    warn!("Failed to send error response: {error}");
                    break;
                }
                if is_fatal {
                    break;
                }
            }
        }
        if control.force_close_requested() {
            break;
        }
    }

    // Returning drops `Framed`, its write buffer, the TLS/TCP stream, and the
    // session extensions. `ConnectionSession`, `QueryCancellation`,
    // `ConnectionPermit`, and the portal store release their resources on
    // drop; no graceful flush/shutdown is attempted.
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

    /// A handler that keeps reporting after an expired write must not wait for
    /// a second deadline.
    #[tokio::test(start_paused = true)]
    async fn an_expired_connection_fails_later_writes_at_once() {
        let control = TransportControl::new(Some(Duration::from_millis(20)));
        control.record_cleanup_timeout();
        let started = tokio::time::Instant::now();
        let blocked = std::future::pending::<PgWireResult<()>>();
        run_with_cleanup(Some(&control), blocked)
            .await
            .expect_err("the connection is already being destroyed");
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[test]
    fn a_cleanup_timeout_is_counted_once_per_connection() {
        use metrics_exporter_prometheus::PrometheusBuilder;

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let control = TransportControl::new(Some(Duration::from_millis(20)));
            control.record_cleanup_timeout();
            control.record_cleanup_timeout();
        });
        let rendered = handle.render();
        for expected in [
            "lakesoul_transport_cleanup_timeout_total 1",
            "lakesoul_forced_closures_total{reason=\"transport_cleanup_timeout\"} 1",
        ] {
            assert!(
                rendered.contains(expected),
                "{expected} missing in:\n{rendered}"
            );
        }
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
