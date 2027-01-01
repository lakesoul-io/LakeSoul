// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A raw extended-protocol client for the pipeline contracts.
//!
//! `tokio-postgres` ends every statement with its own `Sync`. These contracts
//! are about what happens between two `Sync`s, so they build the frontend
//! messages themselves and compare the server's answer frame by frame.

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::support::{Harness, LAKE_USER};

/// Bounds every read, so a missing `ReadyForQuery` fails instead of hanging.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Type OID of `BIGINT`.
const INT8_OID: i32 = 20;

pub(super) struct Wire {
    stream: TcpStream,
    /// Messages queued since the last [`send`](Self::send): one TCP write.
    queued: Vec<u8>,
    /// `BackendKeyData`, for a `CancelRequest`.
    key: Vec<u8>,
}

impl Wire {
    pub(super) async fn connect(h: &Harness) -> Result<Self> {
        let mut stream = TcpStream::connect(h.lake_addr)
            .await
            .context("connect the raw wire client")?;
        stream.set_nodelay(true)?;
        let mut startup = 196_608_i32.to_be_bytes().to_vec();
        for text in ["user", LAKE_USER, "database", &h.lake_namespace, ""] {
            put_text(&mut startup, text);
        }
        stream
            .write_all(&((startup.len() + 4) as i32).to_be_bytes())
            .await?;
        stream.write_all(&startup).await?;
        let mut wire = Self {
            stream,
            queued: Vec::new(),
            key: Vec::new(),
        };
        loop {
            let (kind, body) = wire.read_message().await.context("startup")?;
            match kind {
                b'K' => wire.key = body,
                b'Z' => return Ok(wire),
                b'E' => anyhow::bail!("startup: {}", render(kind, &body)),
                _ => {}
            }
        }
    }

    fn queue(&mut self, kind: u8, body: &[u8]) -> &mut Self {
        self.queued.push(kind);
        self.queued
            .extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        self.queued.extend_from_slice(body);
        self
    }

    pub(super) fn query(&mut self, sql: &str) -> &mut Self {
        let mut body = Vec::new();
        put_text(&mut body, sql);
        self.queue(b'Q', &body)
    }

    /// `Parse`; every parameter is a `BIGINT`.
    pub(super) fn parse(&mut self, name: &str, sql: &str) -> &mut Self {
        let parameters = sql.matches('$').count();
        let mut body = Vec::new();
        put_text(&mut body, name);
        put_text(&mut body, sql);
        body.extend_from_slice(&(parameters as i16).to_be_bytes());
        for _ in 0..parameters {
            body.extend_from_slice(&INT8_OID.to_be_bytes());
        }
        self.queue(b'P', &body)
    }

    /// `Bind` with text parameters and text results.
    pub(super) fn bind(
        &mut self,
        portal: &str,
        statement: &str,
        values: &[i64],
    ) -> &mut Self {
        let mut body = Vec::new();
        put_text(&mut body, portal);
        put_text(&mut body, statement);
        body.extend_from_slice(&0_i16.to_be_bytes());
        body.extend_from_slice(&(values.len() as i16).to_be_bytes());
        for value in values {
            let text = value.to_string();
            body.extend_from_slice(&(text.len() as i32).to_be_bytes());
            body.extend_from_slice(text.as_bytes());
        }
        body.extend_from_slice(&0_i16.to_be_bytes());
        self.queue(b'B', &body)
    }

    pub(super) fn describe_portal(&mut self, portal: &str) -> &mut Self {
        let mut body = vec![b'P'];
        put_text(&mut body, portal);
        self.queue(b'D', &body)
    }

    pub(super) fn describe_statement(&mut self, statement: &str) -> &mut Self {
        let mut body = vec![b'S'];
        put_text(&mut body, statement);
        self.queue(b'D', &body)
    }

    /// `Close` of a portal (`P`) or a prepared statement (`S`).
    pub(super) fn close(&mut self, target: u8, name: &str) -> &mut Self {
        let mut body = vec![target];
        put_text(&mut body, name);
        self.queue(b'C', &body)
    }

    pub(super) fn execute(&mut self, portal: &str, max_rows: i32) -> &mut Self {
        let mut body = Vec::new();
        put_text(&mut body, portal);
        body.extend_from_slice(&max_rows.to_be_bytes());
        self.queue(b'E', &body)
    }

    /// `Parse`/`Bind`/`Execute` of one statement, without a `Sync`.
    pub(super) fn run(&mut self, sql: &str) -> &mut Self {
        self.parse("", sql).bind("", "", &[]).execute("", 0)
    }

    /// The parameterized insert of one `pk_items` row, without a `Sync`.
    pub(super) fn insert(&mut self, id: i64) -> &mut Self {
        self.parse(
            "",
            "INSERT INTO pk_items (id, val, label) VALUES ($1, 1, 'wire')",
        )
        .bind("", "", &[id])
        .execute("", 0)
    }

    pub(super) fn copy_data(&mut self, data: &str) -> &mut Self {
        self.queue(b'd', data.as_bytes())
    }

    pub(super) fn copy_done(&mut self) -> &mut Self {
        self.queue(b'c', &[])
    }

    pub(super) fn sync(&mut self) -> &mut Self {
        self.queue(b'S', &[])
    }

    pub(super) fn terminate(&mut self) -> &mut Self {
        self.queue(b'X', &[])
    }

    /// Sends everything queued in one write.
    pub(super) async fn send(&mut self) -> Result<()> {
        let queued = std::mem::take(&mut self.queued);
        self.stream
            .write_all(&queued)
            .await
            .context("send the queued messages")
    }

    /// Sends the queued messages one by one, with a pause after each.
    pub(super) async fn send_slowly(&mut self) -> Result<()> {
        let queued = std::mem::take(&mut self.queued);
        let mut rest = queued.as_slice();
        while let Some(length) = rest.get(1..).and_then(<[u8]>::first_chunk::<4>) {
            let (message, tail) = rest.split_at(1 + u32::from_be_bytes(*length) as usize);
            self.stream.write_all(message).await?;
            tokio::time::sleep(Duration::from_millis(150)).await;
            rest = tail;
        }
        Ok(())
    }

    /// Sends the queue and a `Flush`, then reads `frames` frames.
    pub(super) async fn flush(&mut self, frames: usize) -> Result<String> {
        self.queue(b'H', &[]).send().await?;
        self.read(frames).await
    }

    /// Sends the queue and a `Sync`, then reads through `ReadyForQuery`.
    pub(super) async fn finish(&mut self) -> Result<String> {
        self.sync().send().await?;
        self.read_until_ready().await
    }

    pub(super) async fn read(&mut self, frames: usize) -> Result<String> {
        let mut read = Vec::new();
        while read.len() < frames {
            read.extend(self.read_frame().await.with_context(|| {
                format!("expected {frames} frames, got {:?}", read.join(" "))
            })?);
        }
        Ok(read.join(" "))
    }

    /// Skips frames until one of type `kind`.
    pub(super) async fn read_until(&mut self, kind: u8) -> Result<String> {
        loop {
            if let Some(frame) = self.read_frame().await?
                && frame.as_bytes()[0] == kind
            {
                return Ok(frame);
            }
        }
    }

    pub(super) async fn read_until_ready(&mut self) -> Result<String> {
        let mut read: Vec<String> = Vec::new();
        while !read.last().is_some_and(|frame| frame.starts_with('Z')) {
            read.extend(self.read_frame().await.with_context(|| {
                format!("no ReadyForQuery after {:?}", read.join(" "))
            })?);
        }
        Ok(read.join(" "))
    }

    /// The next frame, or `None` for one the server may send at any time
    /// (`ParameterStatus`, `NoticeResponse`).
    async fn read_frame(&mut self) -> Result<Option<String>> {
        let (kind, body) = self.read_message().await?;
        Ok((!matches!(kind, b'S' | b'N')).then(|| render(kind, &body)))
    }

    async fn read_message(&mut self) -> Result<(u8, Vec<u8>)> {
        tokio::time::timeout(READ_TIMEOUT, async {
            let kind = self.stream.read_u8().await?;
            let length = self.stream.read_i32().await?;
            ensure!(length >= 4, "invalid message length {length}");
            let mut body = vec![0; length as usize - 4];
            self.stream.read_exact(&mut body).await?;
            Ok((kind, body))
        })
        .await
        .context("timed out waiting for the server")?
    }

    /// What a `CancelRequest` for this connection carries.
    pub(super) fn cancel_key(&self) -> Vec<u8> {
        self.key.clone()
    }
}

/// Sends one `CancelRequest` over a connection of its own.
pub(super) async fn cancel(h: &Harness, key: &[u8]) -> Result<()> {
    let mut request = ((key.len() + 8) as i32).to_be_bytes().to_vec();
    request.extend_from_slice(&80_877_102_i32.to_be_bytes());
    request.extend_from_slice(key);
    let mut stream = TcpStream::connect(h.lake_addr).await?;
    stream.write_all(&request).await.context("CancelRequest")?;
    // The server closes the connection once the request is processed.
    stream.read_to_end(&mut Vec::new()).await?;
    Ok(())
}

fn put_text(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(text.as_bytes());
    body.push(0);
}

/// The protocol's type byte, with the part of the body a test compares.
fn render(kind: u8, body: &[u8]) -> String {
    let detail = match kind {
        b'C' => c_text(body),
        b'D' => row_text(body),
        b'E' => sqlstate(body),
        b'Z' => String::from_utf8_lossy(body).into_owned(),
        _ => return char::from(kind).to_string(),
    };
    format!("{}({detail})", char::from(kind))
}

fn c_text(body: &[u8]) -> String {
    let end = body.iter().position(|byte| *byte == 0);
    String::from_utf8_lossy(&body[..end.unwrap_or(body.len())]).into_owned()
}

fn sqlstate(body: &[u8]) -> String {
    body.split(|byte| *byte == 0)
        .find_map(|field| field.strip_prefix(b"C"))
        .map(|code| String::from_utf8_lossy(code).into_owned())
        .unwrap_or_default()
}

fn row_text(body: &[u8]) -> String {
    let mut rest = &body[2..];
    let mut columns = Vec::new();
    while let Some((length, tail)) = rest.split_first_chunk::<4>() {
        let length = i32::from_be_bytes(*length).max(0) as usize;
        columns.push(String::from_utf8_lossy(&tail[..length]).into_owned());
        rest = &tail[length..];
    }
    columns.join(",")
}
