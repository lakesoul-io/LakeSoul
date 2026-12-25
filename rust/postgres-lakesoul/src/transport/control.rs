// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The boundary between control writes and streamed rows.
//!
//! pgwire's response helpers write rows and control frames through the same
//! sink, so a deadline around a helper would also limit the query behind its
//! rows. [`ControlWriter`] stands in for the client while a helper runs and
//! applies the transport cleanup deadline to the control frames only.

use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use datafusion_postgres::pgwire::api::{
    ClientInfo, ClientPortalStore, PgWireConnectionState, SessionExtensions,
};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::response::TransactionStatus;
use datafusion_postgres::pgwire::messages::startup::SecretKey;
use datafusion_postgres::pgwire::messages::{PgWireBackendMessage, ProtocolVersion};
use futures::Sink;
use rustls::pki_types::CertificateDer;
use tokio::time::{Sleep, sleep};

use super::{TransportControl, cleanup_timeout_error, transport_control};

/// One of the polling methods of a client's `Sink`.
type PollSink<C, E> = fn(Pin<&mut C>, &mut Context<'_>) -> Poll<Result<(), E>>;

/// Everything but the rows of a result or of a `COPY`.
fn is_control(message: &PgWireBackendMessage) -> bool {
    !matches!(
        message,
        PgWireBackendMessage::DataRow(_) | PgWireBackendMessage::CopyData(_)
    )
}

/// A client whose control writes are bounded by the transport cleanup deadline.
///
/// `Sink::poll_ready` runs before the sink sees the frame, and it is where a
/// full buffer blocks. When the client is not ready the writer therefore takes
/// the frame first, holds it, and waits on its behalf: without a deadline for a
/// row, under the cleanup deadline for a control frame. At most one frame is
/// held, and only while the client is not ready.
///
/// Call [`finish`](Self::finish) once the helper returns, because the last
/// frame may still be held. Dropping the writer instead, as a cancelled
/// statement does, discards that frame like any other interrupted send.
pub(crate) struct ControlWriter<'a, C> {
    client: &'a mut C,
    control: Option<Arc<TransportControl>>,
    /// The last `poll_ready` found the client ready for a frame.
    ready: bool,
    /// The frame waiting for the client to become ready.
    held: Option<PgWireBackendMessage>,
    /// A transaction status set after `held`; see `set_transaction_status`.
    held_status: Option<TransactionStatus>,
    /// The client's latest frame is a control frame, so flushing is bounded.
    flushing_control: bool,
    /// Started when the current control frame first blocks.
    deadline: Option<Pin<Box<Sleep>>>,
}

impl<'a, C> ControlWriter<'a, C>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin,
    C::Error: Into<PgWireError>,
{
    pub(crate) fn new(client: &'a mut C) -> Self {
        let control = transport_control(client);
        Self {
            client,
            control,
            ready: false,
            held: None,
            held_status: None,
            flushing_control: false,
            deadline: None,
        }
    }

    /// Hands the client the frame still held, then returns `result`. The
    /// helper's own error wins over a failure to deliver that frame.
    pub(crate) async fn finish<T>(mut self, result: PgWireResult<T>) -> PgWireResult<T> {
        let delivered = poll_fn(|cx| self.poll_held(cx)).await;
        let value = result?;
        delivered?;
        Ok(value)
    }

    fn poll_held(&mut self, cx: &mut Context<'_>) -> Poll<PgWireResult<()>> {
        let Some(message) = &self.held else {
            return Poll::Ready(Ok(()));
        };
        let bounded = is_control(message);
        let polled = ready!(self.poll_client(cx, bounded, C::poll_ready));
        let message = self.held.take();
        polled?;
        if let Some(message) = message {
            self.accept(message)?;
        }
        if let Some(status) = self.held_status.take() {
            self.client.set_transaction_status(status);
        }
        Poll::Ready(Ok(()))
    }

    /// Polls the client, applying the cleanup deadline to a `bounded` wait.
    fn poll_client(
        &mut self,
        cx: &mut Context<'_>,
        bounded: bool,
        poll: PollSink<C, C::Error>,
    ) -> Poll<PgWireResult<()>> {
        // The connection is already condemned: never retry on its socket.
        if let Some(control) = &self.control
            && control.force_close_requested()
        {
            return Poll::Ready(Err(cleanup_timeout_error()));
        }
        if let Poll::Ready(result) = poll(Pin::new(&mut *self.client), cx) {
            return Poll::Ready(result.map_err(Into::into));
        }
        if bounded
            && let Some(control) = &self.control
            && let Some(timeout) = control.cleanup_timeout()
        {
            let deadline = self
                .deadline
                .get_or_insert_with(|| Box::pin(sleep(timeout)));
            ready!(deadline.as_mut().poll(cx));
            control.record_cleanup_timeout();
            return Poll::Ready(Err(cleanup_timeout_error()));
        }
        Poll::Pending
    }

    fn accept(&mut self, message: PgWireBackendMessage) -> PgWireResult<()> {
        self.flushing_control = is_control(&message);
        Pin::new(&mut *self.client)
            .start_send(message)
            .map_err(Into::into)
    }
}

impl<C> Sink<PgWireBackendMessage> for ControlWriter<'_, C>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin,
    C::Error: Into<PgWireError>,
{
    type Error = PgWireError;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this
            .control
            .as_ref()
            .is_some_and(|c| c.force_close_requested())
        {
            return Poll::Ready(Err(cleanup_timeout_error()));
        }
        ready!(this.poll_held(cx))?;
        // A client that is not ready does not block the caller yet: the frame
        // it is about to send decides whether the wait is bounded.
        this.ready = match Pin::new(&mut *this.client).poll_ready(cx) {
            Poll::Ready(result) => {
                result.map_err(Into::into)?;
                true
            }
            Poll::Pending => false,
        };
        Poll::Ready(Ok(()))
    }

    fn start_send(
        self: Pin<&mut Self>,
        item: PgWireBackendMessage,
    ) -> Result<(), Self::Error> {
        let this = self.get_mut();
        this.deadline = None;
        if std::mem::take(&mut this.ready) {
            this.accept(item)
        } else {
            this.held = Some(item);
            Ok(())
        }
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        ready!(this.poll_held(cx))?;
        this.poll_client(cx, this.flushing_control, C::poll_flush)
    }

    fn poll_close(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        ready!(this.poll_held(cx))?;
        this.poll_client(cx, true, C::poll_close)
    }
}

impl<C> ClientInfo for ControlWriter<'_, C>
where
    C: ClientInfo,
{
    fn socket_addr(&self) -> SocketAddr {
        self.client.socket_addr()
    }

    fn is_secure(&self) -> bool {
        self.client.is_secure()
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.client.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.client.set_protocol_version(version);
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.client.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.client.set_pid_and_secret_key(pid, secret_key);
    }

    fn state(&self) -> PgWireConnectionState {
        self.client.state()
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        self.client.set_state(new_state);
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.held_status
            .unwrap_or_else(|| self.client.transaction_status())
    }

    /// A status set while a frame is held waits for that frame. pgwire opens
    /// the block after sending the response to `BEGIN`, and a `BEGIN` whose
    /// response is interrupted must not leave the client in a transaction.
    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        if self.held.is_some() {
            self.held_status = Some(new_status);
        } else {
            self.client.set_transaction_status(new_status);
        }
    }

    fn metadata(&self) -> &HashMap<String, String> {
        self.client.metadata()
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        self.client.metadata_mut()
    }

    fn session_extensions(&self) -> &SessionExtensions {
        self.client.session_extensions()
    }

    fn sni_server_name(&self) -> Option<&str> {
        self.client.sni_server_name()
    }

    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        self.client.client_certificates()
    }
}

impl<C> ClientPortalStore for ControlWriter<'_, C>
where
    C: ClientPortalStore,
{
    type PortalStore = C::PortalStore;

    fn portal_store(&self) -> &Self::PortalStore {
        self.client.portal_store()
    }
}

/// These tests drive pgwire's own response helpers over an in-memory pipe, so
/// the blocking points are the ones a real connection has. Time is paused:
/// deadlines do not depend on the speed of the machine.
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use datafusion_postgres::pgwire::api::DefaultClient;
    use datafusion_postgres::pgwire::api::copy::send_copy_out_response;
    use datafusion_postgres::pgwire::api::query::{
        send_execution_response, send_query_response,
    };
    use datafusion_postgres::pgwire::api::results::{CopyResponse, QueryResponse, Tag};
    use datafusion_postgres::pgwire::messages::copy::CopyData;
    use datafusion_postgres::pgwire::messages::data::DataRow;
    use datafusion_postgres::pgwire::tokio::server::PgWireMessageServerCodec;
    use futures::{SinkExt, Stream, StreamExt, stream};
    use tokio::io::{AsyncReadExt, DuplexStream};
    use tokio_util::codec::Framed;

    use super::*;

    const CLEANUP: Duration = Duration::from_millis(20);
    /// Far past the cleanup deadline.
    const SLOW: Duration = Duration::from_secs(60);
    /// Longer than any test needs. A paused clock reaches it at once when
    /// nothing else can make progress, so a stuck test fails instead of hanging.
    const LIMIT: Duration = Duration::from_secs(3600);
    /// One value this long fills the client's write buffer, so the next frame
    /// waits for the pipe.
    const LARGE: usize = 64 * 1024;
    /// Encoded sizes of a one-column `CopyOutResponse` and of `CopyDone`.
    const COPY_OUT_FRAME: usize = 10;
    const COPY_DONE_FRAME: usize = 5;

    type TestClient = Framed<DuplexStream, PgWireMessageServerCodec<String>>;

    /// A server connection whose peer accepts `pipe` bytes before it reads.
    fn connect(
        pipe: usize,
        cleanup: Option<Duration>,
    ) -> (TestClient, DuplexStream, Arc<TransportControl>) {
        let (server, peer) = tokio::io::duplex(pipe);
        let info = DefaultClient::new(SocketAddr::from(([127, 0, 0, 1], 5432)), false);
        let client = Framed::new(server, PgWireMessageServerCodec::new(info));
        let control = client
            .session_extensions()
            .get_or_insert_with(|| TransportControl::new(cleanup));
        (client, peer, control)
    }

    async fn in_time<T>(wait: impl Future<Output = T>) -> T {
        tokio::time::timeout(LIMIT, wait)
            .await
            .expect("nothing can make progress")
    }

    async fn read_after(mut peer: DuplexStream, delay: Duration) -> Vec<u8> {
        sleep(delay).await;
        let mut bytes = Vec::new();
        peer.read_to_end(&mut bytes).await.expect("read the pipe");
        bytes
    }

    /// The type bytes of the complete frames in `bytes`.
    fn frame_types(mut bytes: &[u8]) -> String {
        let mut types = String::new();
        while bytes.len() >= 5 {
            let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
            let end = 1 + length as usize;
            if bytes.len() < end {
                break;
            }
            types.push(char::from(bytes[0]));
            bytes = &bytes[end..];
        }
        types
    }

    fn large_row() -> PgWireResult<DataRow> {
        Ok(DataRow::new(BytesMut::from(vec![0; LARGE].as_slice()), 1))
    }

    fn large_copy_data() -> PgWireResult<CopyData> {
        Ok(CopyData::new(Bytes::from(vec![0; LARGE])))
    }

    async fn send_rows(
        client: &mut TestClient,
        rows: impl Stream<Item = PgWireResult<DataRow>> + Send + 'static,
    ) -> PgWireResult<()> {
        let response = QueryResponse::new(Arc::new(Vec::new()), rows);
        let mut writer = ControlWriter::new(client);
        let sent = send_query_response(&mut writer, response, true).await;
        writer.finish(sent).await
    }

    async fn send_copy(
        client: &mut TestClient,
        format: i8,
        data: impl Stream<Item = PgWireResult<CopyData>> + Send + 'static,
    ) -> PgWireResult<()> {
        let response = CopyResponse::new(format, 1, data);
        let mut writer = ControlWriter::new(client);
        let sent = send_copy_out_response(&mut writer, response).await;
        writer.finish(sent).await
    }

    fn assert_expired(result: PgWireResult<()>, control: &TransportControl) {
        let error = result.expect_err("the blocked control write must fail");
        assert!(matches!(error, PgWireError::IoError(_)), "{error:?}");
        assert!(control.cleanup_timed_out());
        assert!(control.force_close_requested());
    }

    /// A slow handler still has its full cleanup budget when the first
    /// write blocks. The pipe only has room for one byte of BindComplete.
    #[tokio::test(start_paused = true)]
    async fn preparing_a_control_response_does_not_spend_its_write_budget() {
        use datafusion_postgres::pgwire::messages::extendedquery::BindComplete;
        let (mut client, peer, control) = connect(1, Some(CLEANUP));
        let mut writer = ControlWriter::new(&mut client);
        sleep(SLOW).await;
        let reader = tokio::spawn(read_after(peer, CLEANUP / 2));
        let sent =
            in_time(writer.send(PgWireBackendMessage::BindComplete(BindComplete::new())))
                .await;
        in_time(writer.finish(sent))
            .await
            .expect("healthy slow handler");
        drop(client);
        assert_eq!(frame_types(&in_time(reader).await.expect("reader")), "2");
        assert!(!control.force_close_requested());
    }

    /// `feed(CommandComplete)` blocks in `poll_ready`, flushing the last row,
    /// before the sink sees which frame comes next.
    #[tokio::test(start_paused = true)]
    async fn command_complete_behind_a_large_row_is_bounded() {
        let (mut client, peer, control) = connect(1024, Some(CLEANUP));
        let started = tokio::time::Instant::now();
        let send = send_rows(&mut client, stream::iter([large_row()]));
        let sent = tokio::time::timeout(SLOW, send)
            .await
            .expect("the cleanup deadline ends the wait");
        assert_expired(sent, &control);
        assert!(started.elapsed() >= CLEANUP);
        drop(client);
        assert_eq!(frame_types(&read_after(peer, Duration::ZERO).await), "T");
    }

    /// Neither a query that is slow to produce rows nor a client that is slow
    /// to read them runs into the cleanup deadline.
    #[tokio::test(start_paused = true)]
    async fn slow_rows_are_not_bounded() {
        let (mut client, peer, control) = connect(1024, Some(CLEANUP));
        let reader = tokio::spawn(read_after(peer, 10 * SLOW));
        let rows = stream::iter(0..3).then(|_| async {
            sleep(SLOW).await;
            large_row()
        });
        in_time(send_rows(&mut client, rows))
            .await
            .expect("rows are sent");
        in_time(client.flush())
            .await
            .expect("the reader drains the pipe");
        drop(client);
        assert!(!control.force_close_requested());
        let bytes = in_time(reader).await.expect("reader");
        assert_eq!(frame_types(&bytes), "TDDDC");
    }

    #[tokio::test(start_paused = true)]
    async fn a_disabled_deadline_keeps_waiting() {
        let (mut client, _peer, control) = connect(1024, None);
        let send = send_rows(&mut client, stream::iter([large_row()]));
        tokio::time::timeout(SLOW, send)
            .await
            .expect_err("nothing bounds the write");
        assert!(!control.force_close_requested());
    }

    /// The pipe holds exactly the frames before the one under test, so that
    /// frame is the one that blocks.
    #[tokio::test(start_paused = true)]
    async fn every_final_copy_out_frame_is_bounded() {
        let failure = Err(PgWireError::QueryCanceled);
        for (blocked, pipe, data, delivered) in [
            ("CopyDone", COPY_OUT_FRAME, vec![], "H"),
            (
                "CommandComplete",
                COPY_OUT_FRAME + COPY_DONE_FRAME,
                vec![],
                "Hc",
            ),
            ("CopyFail", COPY_OUT_FRAME, vec![failure], "H"),
        ] {
            let (mut client, peer, control) = connect(pipe, Some(CLEANUP));
            let send = send_copy(&mut client, 0, stream::iter(data));
            let sent = tokio::time::timeout(SLOW, send)
                .await
                .unwrap_or_else(|_| panic!("{blocked} must be bounded"));
            assert_expired(sent, &control);
            drop(client);
            let bytes = read_after(peer, Duration::ZERO).await;
            assert_eq!(frame_types(&bytes), delivered, "{blocked}");
        }
    }

    /// A slow reader of `CopyData` receives, byte for byte, what pgwire sends
    /// without the writer: binary format, trailer and row count included.
    #[tokio::test(start_paused = true)]
    async fn slow_copy_data_is_not_bounded_or_changed() {
        let data = || stream::iter([large_copy_data(), large_copy_data()]);

        let (mut client, peer, _control) = connect(1024, None);
        let reader = tokio::spawn(read_after(peer, Duration::ZERO));
        let copy = CopyResponse::new(1, 1, data());
        in_time(send_copy_out_response(&mut client, copy))
            .await
            .expect("pgwire sends the copy");
        drop(client);
        let expected = in_time(reader).await.expect("reader");
        assert_eq!(frame_types(&expected), "HdddcC");

        let (mut client, peer, control) = connect(1024, Some(CLEANUP));
        let reader = tokio::spawn(read_after(peer, SLOW));
        in_time(send_copy(&mut client, 1, data()))
            .await
            .expect("the writer sends the copy");
        drop(client);
        assert!(!control.force_close_requested());
        assert!(in_time(reader).await.expect("reader") == expected);
    }

    /// An error raised by the rows reaches the caller after the rows before it
    /// reached the client.
    #[tokio::test(start_paused = true)]
    async fn a_failing_row_keeps_its_error_and_the_rows_before_it() {
        let (mut client, peer, control) = connect(1024, Some(CLEANUP));
        let reader = tokio::spawn(read_after(peer, SLOW));
        let failure = Err(PgWireError::QueryCanceled);
        let rows = stream::iter([large_row(), large_row(), failure]);
        let error = in_time(send_rows(&mut client, rows))
            .await
            .expect_err("a row fails");
        assert!(matches!(error, PgWireError::QueryCanceled), "{error:?}");
        in_time(client.flush())
            .await
            .expect("the reader drains the pipe");
        drop(client);
        assert!(!control.force_close_requested());
        let bytes = in_time(reader).await.expect("reader");
        assert_eq!(frame_types(&bytes), "TDD");
    }

    /// A block opens only once the response to its `BEGIN` left the writer.
    #[tokio::test(start_paused = true)]
    async fn a_transaction_status_waits_for_the_frame_before_it() {
        let (mut client, peer, _control) = connect(1024, Some(CLEANUP));
        let row = large_row().expect("row");
        client
            .feed(PgWireBackendMessage::DataRow(row))
            .await
            .expect("the row fits the write buffer");

        let mut writer = ControlWriter::new(&mut client);
        send_execution_response(&mut writer, Tag::new("BEGIN"))
            .await
            .expect("the writer holds the frame");
        writer.set_transaction_status(TransactionStatus::Transaction);
        assert_eq!(writer.transaction_status(), TransactionStatus::Transaction);
        drop(writer);
        assert_eq!(client.transaction_status(), TransactionStatus::Idle);

        let mut writer = ControlWriter::new(&mut client);
        send_execution_response(&mut writer, Tag::new("BEGIN"))
            .await
            .expect("the writer holds the frame");
        writer.set_transaction_status(TransactionStatus::Transaction);
        let reader = tokio::spawn(read_after(peer, Duration::ZERO));
        in_time(writer.finish(Ok(())))
            .await
            .expect("the client accepts the frame");
        assert_eq!(client.transaction_status(), TransactionStatus::Transaction);

        // Accepted is not flushed: the end of the row and the frame may still
        // be in the client's buffer.
        in_time(client.flush())
            .await
            .expect("the reader drains the pipe");
        drop(client);
        let bytes = in_time(reader).await.expect("reader");
        assert_eq!(frame_types(&bytes), "DC");
    }
}
