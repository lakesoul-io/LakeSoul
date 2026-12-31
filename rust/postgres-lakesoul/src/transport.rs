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

use std::collections::HashMap;
use std::io::{Error as IoError, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire::api::cancel::CancelHandler;
use datafusion_postgres::pgwire::api::copy::CopyHandler;
use datafusion_postgres::pgwire::api::query::{
    ExtendedQueryHandler, send_ready_for_query,
};
use datafusion_postgres::pgwire::api::store::{Entry, PortalStore};
use datafusion_postgres::pgwire::api::{
    ClientInfo, ClientPortalStore, DEFAULT_NAME, ErrorHandler, PgWireConnectionState,
    PgWireServerHandlers,
};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::extendedquery::{
    Close, CloseComplete, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use datafusion_postgres::pgwire::messages::{
    PgWireBackendMessage, PgWireFrontendMessage,
};
use datafusion_postgres::pgwire::tokio::TlsAcceptor;
use datafusion_postgres::pgwire::tokio::server::{
    negotiate_tls, process_error, process_message,
};
use datafusion_postgres::{TcpKeepalive, set_tcp_keepalive};
use futures::{Sink, SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::yield_now;
use tokio::time::sleep;
use tokio_postgres::error::SqlState;
use tracing::{debug, info, warn};

use crate::cancel::with_cancellation;
use crate::copy_in::abort_copy;
use crate::pg_error::sqlstate_error;
use crate::server::connection_session;
use crate::transaction::{
    PipelineStart, abort_implicit_transaction, begin_pipeline, pipeline_start,
};

mod control;

pub(crate) use control::ControlWriter;

const STARTUP_TIMEOUT_MILLIS: u64 = 60_000;

/// [`read_closes`] lets other tasks run each time it has read this many
/// messages: a client that sends them fast enough never makes it wait.
const CLOSES_PER_YIELD: u64 = 256;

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

/// The valid `Close`s between an `Execute` and the message after them.
///
/// They have to be read before the `Execute` runs, but take effect only once it
/// has succeeded. A client can send any number of them, so a name is kept only
/// if closing it can have an effect, and only once; every other `Close` is just
/// counted. The names kept are thus bounded by the portals and statements that
/// the connection holds anyway, plus those that the `Execute` can create, and
/// not by the number of messages.
#[derive(Default)]
struct Closes {
    count: u64,
    /// Target type and name, with the position of the first `Close` for them.
    targets: HashMap<(u8, Option<String>), u64>,
}

impl Closes {
    fn push(&mut self, close: Close, has_effect: bool) -> PgWireResult<()> {
        let position = self.count;
        self.count = position.checked_add(1).ok_or_else(|| {
            sqlstate_error(
                &SqlState::PROGRAM_LIMIT_EXCEEDED,
                "too many Close messages after an Execute",
            )
        })?;
        if has_effect {
            self.targets
                .entry((close.target_type, close.name))
                .or_insert(position);
        }
        Ok(())
    }

    /// One item for every message, in their order: the `Close` to process, or
    /// `None` for one that only needs its answer.
    fn into_messages(self) -> impl Iterator<Item = Option<Close>> {
        let mut targets: Vec<_> = self.targets.into_iter().collect();
        targets.sort_unstable_by_key(|(_, position)| *position);
        let mut targets = targets.into_iter().peekable();
        (0..self.count).map(move |position| {
            targets
                .next_if(|(_, first)| *first == position)
                .map(|((target_type, name), _)| Close::new(target_type, name))
        })
    }
}

/// Reads the `Close`s that follow an `Execute`. Some drivers close the portal
/// before `Sync`, and a valid `Close` cannot fail, so none of them tells whether
/// the statement is alone. The first other message does. It is left in `next`
/// for the connection loop. Returns `None` if the connection ends first.
///
/// Dropping the future drops the `Close`s, but never the other message.
async fn read_closes<S, E>(
    messages: &mut S,
    next: &mut Option<PgWireFrontendMessage>,
    has_effect: impl Fn(&S, &Close) -> bool,
) -> PgWireResult<Option<Closes>>
where
    S: Stream<Item = Result<PgWireFrontendMessage, E>> + Unpin,
{
    let mut closes = Closes::default();
    loop {
        match messages.next().await {
            Some(Ok(PgWireFrontendMessage::Close(close)))
                if matches!(
                    close.target_type,
                    TARGET_TYPE_BYTE_PORTAL | TARGET_TYPE_BYTE_STATEMENT
                ) =>
            {
                let has_effect = has_effect(messages, &close);
                closes.push(close, has_effect)?;
                if closes.count.is_multiple_of(CLOSES_PER_YIELD) {
                    yield_now().await;
                }
            }
            Some(Ok(message)) => {
                *next = Some(message);
                return Ok(Some(closes));
            }
            Some(Err(_)) | None => return Ok(None),
        }
    }
}

/// Opens the implicit transaction of a pipeline if executing `portal` starts
/// one. Returns the `Close`s it had to read for that, to be answered after the
/// `Execute`, or `None` if the connection ends first.
async fn start_pipeline<C, E>(
    client: &mut C,
    next: &mut Option<PgWireFrontendMessage>,
    portal: &str,
) -> PgWireResult<Option<Closes>>
where
    C: HookClient + Stream<Item = Result<PgWireFrontendMessage, E>> + Unpin,
{
    let mut closes = Closes::default();
    match pipeline_start(client, portal) {
        PipelineStart::No => return Ok(Some(closes)),
        PipelineStart::Now => {}
        PipelineStart::UnlessAlone => {
            let Some(Entry::Value(running)) = client.portal_store().get_portal(portal)
            else {
                return Ok(Some(closes));
            };
            // To the client the statement is running, so a cancel request has
            // to find it. Waiting for the client uses no statement slot, and
            // `statement_timeout` starts with the work.
            let session = connection_session(client)?;
            let waiting = session.cancellation.begin_statement(None, None)?;
            waiting.discard();
            let has_effect =
                |client: &C, close: &Close| session.can_close(client, &running, close);
            let read =
                with_cancellation(&waiting, read_closes(client, next, has_effect)).await;
            session.cancellation.finish_execution(&waiting);
            match read.map_err(|interruption| interruption.error())?? {
                Some(read) => closes = read,
                None => return Ok(None),
            }
            if matches!(next, Some(PgWireFrontendMessage::Sync(_))) {
                return Ok(Some(closes));
            }
        }
    }
    begin_pipeline(client).await?;
    Ok(Some(closes))
}

/// Processes the `Close`s read ahead of an `Execute` that has succeeded.
async fn answer_closes<C, H>(
    client: &mut C,
    handler: &H,
    closes: Closes,
) -> PgWireResult<()>
where
    H: ExtendedQueryHandler,
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore<Statement = H::Statement>,
    C::Error: std::fmt::Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    for close in closes.into_messages() {
        if let Some(close) = close {
            handler.on_close(client, close).await?;
        } else {
            let mut writer = ControlWriter::new(client);
            let answer = PgWireBackendMessage::CloseComplete(CloseComplete::new());
            let sent = writer.send(answer).await;
            writer.finish(sent).await?;
        }
    }
    Ok(())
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
    // The message that ended a look-ahead: it was read, but not processed yet.
    let mut next = None;

    loop {
        let message = if let Some(message) = next.take() {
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
        let mut closes = Closes::default();
        let started = match &message {
            PgWireFrontendMessage::Execute(execute)
                if matches!(socket.state(), PgWireConnectionState::ReadyForQuery) =>
            {
                let portal = execute.name.as_deref().unwrap_or(DEFAULT_NAME);
                match start_pipeline(&mut socket, &mut next, portal).await {
                    Ok(Some(read)) => {
                        closes = read;
                        Ok(())
                    }
                    Ok(None) => break,
                    Err(error) => Err(error),
                }
            }
            _ => Ok(()),
        };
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
        // An error skips to `Sync`, and the `Close`s before it with the rest.
        let result = match result {
            Ok(()) => {
                answer_closes(&mut socket, extended_query_handler.as_ref(), closes).await
            }
            Err(error) => Err(error),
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
    use datafusion_postgres::pgwire::messages::extendedquery::Sync;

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

    fn close(target_type: u8, name: &str) -> PgWireFrontendMessage {
        let name = (!name.is_empty()).then(|| name.to_string());
        PgWireFrontendMessage::Close(Close::new(target_type, name))
    }

    /// Runs [`read_closes`] over `messages`; names that start with `real` have
    /// something to close. Returns its result, what it left in `next`, and how
    /// many messages it did not read.
    async fn read(
        messages: Vec<PgWireFrontendMessage>,
    ) -> (Option<Closes>, Option<PgWireFrontendMessage>, usize) {
        let mut messages =
            futures::stream::iter(messages.into_iter().map(Ok::<_, IoError>));
        let mut next = None;
        let closes = read_closes(&mut messages, &mut next, |_, close| {
            close
                .name
                .as_deref()
                .is_none_or(|name| name.starts_with("real"))
        })
        .await
        .expect("the count does not overflow");
        (closes, next, messages.count().await)
    }

    /// The kept `Close`s come back once, at the place of their first message.
    #[tokio::test]
    async fn closes_keep_their_order_and_number() {
        let (portal, statement) = (TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT);
        let (closes, next, unread) = read(vec![
            close(portal, "missing"),
            close(statement, "real_z"),
            close(portal, ""),
            close(portal, "real_a"),
            close(statement, "real_z"),
            close(portal, "real_z"),
            close(portal, "missing"),
            PgWireFrontendMessage::Sync(Sync::new()),
        ])
        .await;
        let messages: Vec<_> = closes.expect("connected").into_messages().collect();
        let name = |name: &str| Some(name.to_string());
        assert_eq!(
            messages,
            [
                None,
                Some(Close::new(statement, name("real_z"))),
                Some(Close::new(portal, None)),
                Some(Close::new(portal, name("real_a"))),
                None,
                Some(Close::new(portal, name("real_z"))),
                None,
            ]
        );
        assert!(matches!(next, Some(PgWireFrontendMessage::Sync(_))));
        assert_eq!(unread, 0);
    }

    /// The first other message is left for the connection loop, and nothing
    /// after it is read. An invalid `Close` counts as one.
    #[tokio::test]
    async fn closes_end_at_the_first_other_message() {
        let valid = || close(TARGET_TYPE_BYTE_PORTAL, "real");
        let sync = || PgWireFrontendMessage::Sync(Sync::new());
        let (closes, next, unread) =
            read(vec![valid(), close(b'x', "real"), valid(), sync()]).await;
        assert_eq!(closes.expect("connected").count, 1);
        assert!(matches!(
            next,
            Some(PgWireFrontendMessage::Close(close)) if close.target_type == b'x'
        ));
        assert_eq!(unread, 2);

        let (closes, next, _) = read(vec![valid(), valid()]).await;
        assert!(closes.is_none() && next.is_none(), "the connection ended");
    }

    /// Names without anything to close, and repeated ones, cost no memory.
    #[test]
    fn closes_do_not_keep_unknown_names() {
        const MISSING: u64 = 100_000;
        let mut closes = Closes::default();
        for index in 0..MISSING {
            let name = Some(format!("missing_{index}"));
            closes
                .push(Close::new(TARGET_TYPE_BYTE_STATEMENT, name), false)
                .expect("count");
        }
        assert_eq!(closes.targets.capacity(), 0);
        for _ in 0..MISSING {
            let name = Some("real".to_string());
            closes
                .push(Close::new(TARGET_TYPE_BYTE_STATEMENT, name), true)
                .expect("count");
        }
        assert_eq!(closes.targets.len(), 1);
        let kept: Vec<_> = closes
            .into_messages()
            .enumerate()
            .filter_map(|(position, close)| close.map(|_| position))
            .collect();
        assert_eq!(kept, [MISSING as usize]);
    }

    #[test]
    fn too_many_closes_are_an_error() {
        let mut closes = Closes {
            count: u64::MAX,
            ..Closes::default()
        };
        let error = closes
            .push(Close::new(TARGET_TYPE_BYTE_PORTAL, None), true)
            .expect_err("the count would overflow");
        assert!(
            matches!(&error, PgWireError::UserError(info) if info.code == "54000"),
            "{error:?}"
        );
        assert!(closes.targets.is_empty());
    }

    /// Messages that are always ready do not keep a cancel request, which
    /// another task handles, from being seen.
    #[tokio::test]
    async fn reading_closes_lets_other_tasks_run() {
        let other = tokio::spawn(async {});
        let mut messages = Vec::new();
        for _ in 0..CLOSES_PER_YIELD {
            messages.push(close(TARGET_TYPE_BYTE_PORTAL, "missing"));
        }
        read(messages).await;
        assert!(other.is_finished());
    }
}
