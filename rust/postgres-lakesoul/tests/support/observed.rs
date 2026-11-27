// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Connections whose driver can be asked what the server reported.
//!
//! `tokio-postgres` applies every `ParameterStatus` to its `Connection`, but
//! the harness's usual driver task owns that value and exposes nothing. Here
//! the driver task answers requests between polls instead, so a test reads the
//! `ParameterStatus` value (and the notices) the client actually received. This
//! works the same against LakeSoul and against the PostgreSQL reference, so the
//! two can be compared directly.

use std::task::Poll;

use anyhow::{Context, Result, anyhow};
use tokio::sync::{mpsc, oneshot};
use tokio_postgres::{AsyncMessage, Client, Config, NoTls};

use super::{Harness, OPERATION_TIMEOUT, configure_session, lake_config};

enum Request {
    /// The last value the server reported for a parameter.
    Parameter(String, oneshot::Sender<Option<String>>),
    /// The SQLSTATEs of the notices received since the last request.
    Notices(oneshot::Sender<Vec<String>>),
}

/// Asks one connection's driver what the server reported to it.
pub struct ParameterProbe {
    requests: mpsc::UnboundedSender<Request>,
}

impl ParameterProbe {
    /// The value of `name` from the last `ParameterStatus` the client received
    /// before every response to its earlier requests.
    ///
    /// PostgreSQL may report a parameter after `CommandComplete`, just before
    /// `ReadyForQuery`. An empty query first is a full round trip after
    /// everything sent so far, so the driver has read every earlier message
    /// before it answers.
    pub async fn parameter(&self, client: &Client, name: &str) -> Result<Option<String>> {
        client
            .simple_query("")
            .await
            .context("parameter probe: synchronizing round trip")?;
        let (reply, answer) = oneshot::channel();
        self.requests
            .send(Request::Parameter(name.to_string(), reply))
            .map_err(|_| anyhow!("parameter probe: the connection driver ended"))?;
        answer
            .await
            .context("parameter probe: the connection driver ended")
    }

    /// The SQLSTATEs of the notices and warnings received since the last call.
    pub async fn take_notices(&self, client: &Client) -> Result<Vec<String>> {
        client
            .simple_query("")
            .await
            .context("notice probe: synchronizing round trip")?;
        let (reply, answer) = oneshot::channel();
        self.requests
            .send(Request::Notices(reply))
            .map_err(|_| anyhow!("notice probe: the connection driver ended"))?;
        answer
            .await
            .context("notice probe: the connection driver ended")
    }
}

impl Harness {
    /// A configured LakeSoul connection with a [`ParameterProbe`].
    pub async fn connect_lake_observed(&self) -> Result<(Client, ParameterProbe)> {
        let config = self
            .state
            .authenticated(lake_config(self.lake_addr, &self.lake_namespace))?;
        self.connect_observed(&config, false).await
    }

    /// A configured PostgreSQL reference connection with a [`ParameterProbe`].
    pub async fn connect_reference_observed(&self) -> Result<(Client, ParameterProbe)> {
        let config = self.state.reference_config.clone();
        self.connect_observed(&config, true).await
    }

    async fn connect_observed(
        &self,
        config: &Config,
        reference: bool,
    ) -> Result<(Client, ParameterProbe)> {
        let mut config = config.clone();
        config
            .application_name("sql_compat_observed")
            .connect_timeout(OPERATION_TIMEOUT);
        let (client, mut connection) =
            tokio::time::timeout(OPERATION_TIMEOUT, config.connect(NoTls))
                .await
                .context("connect observed client timed out")?
                .context("connect observed client")?;
        let (requests, mut pending) = mpsc::unbounded_channel::<Request>();
        let task = tokio::spawn(async move {
            let mut notices = Vec::new();
            let driven = futures::future::poll_fn(|cx| {
                // Read every message the server sent so far before answering,
                // so an answer reflects all of them.
                let ended = loop {
                    match connection.poll_message(cx) {
                        Poll::Ready(Some(Ok(AsyncMessage::Notice(notice)))) => {
                            notices.push(notice.code().code().to_string());
                        }
                        Poll::Ready(Some(Ok(_))) => {}
                        Poll::Ready(Some(Err(error))) => break Some(Err(error)),
                        Poll::Ready(None) => break Some(Ok(())),
                        Poll::Pending => break None,
                    }
                };
                while let Poll::Ready(Some(request)) = pending.poll_recv(cx) {
                    match request {
                        Request::Parameter(name, reply) => {
                            let _ = reply
                                .send(connection.parameter(&name).map(str::to_owned));
                        }
                        Request::Notices(reply) => {
                            let _ = reply.send(std::mem::take(&mut notices));
                        }
                    }
                }
                match ended {
                    Some(result) => Poll::Ready(result),
                    None => Poll::Pending,
                }
            })
            .await;
            if let Err(error) = driven {
                eprintln!("sql-compat observed connection ended: {error}");
            }
        });
        self.state.connections.lock().push(task);
        configure_session(&client).await?;
        if reference {
            client
                .batch_execute(&format!(
                    "SET search_path TO {}, pg_catalog",
                    self.reference_schema
                ))
                .await?;
        }
        Ok((client, ParameterProbe { requests }))
    }
}
